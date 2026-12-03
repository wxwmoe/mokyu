-- Generated from the complete postgres migration chain through 20261204010318.
-- Do not edit directly. The initializer owns deployment metadata and migration history.

SET LOCAL check_function_bodies = false;
SET LOCAL standard_conforming_strings = on;
SET LOCAL default_tablespace = '';
SET LOCAL default_table_access_method = heap;

CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;

CREATE FUNCTION public.advance_authorization_revision() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.authorization_revision=OLD.authorization_revision+1;
    RETURN NEW;
END $$;

CREATE FUNCTION public.bucket_settings_revision() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.settings_revision:=OLD.settings_revision+1;
    RETURN NEW;
END $$;

CREATE FUNCTION public.bump_node_directory() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE singleton;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.capture_object_version() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE mode_value SMALLINT;
    next_seq BIGINT;
BEGIN
    IF (TG_OP='INSERT' AND NEW.stream_id IS NULL) OR (TG_OP='UPDATE' AND (OLD.stream_id IS NOT DISTINCT FROM NEW.stream_id OR OLD.version_switch<>NEW.version_switch)) THEN
        RETURN NEW;
    END IF;
    SELECT version_mode INTO STRICT mode_value FROM buckets WHERE id=NEW.bucket_id FOR SHARE;
    IF mode_value>0 THEN
        UPDATE object_version_clocks SET version_seq=version_seq+1 WHERE bucket_id=NEW.bucket_id RETURNING version_seq INTO next_seq;
        IF mode_value=2 THEN
            DELETE FROM object_versions WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND version_id='null';
        END IF;
        INSERT INTO object_versions(bucket_id,object_key,seq,version_id,stream_id,modified_us)
            VALUES(NEW.bucket_id,NEW.object_key,next_seq,CASE WHEN mode_value=1 THEN replace(gen_random_uuid()::text,'-','') ELSE 'null' END,NEW.stream_id,(extract(epoch FROM clock_timestamp())*1000000)::bigint);
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.capture_time_point() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (TG_OP='INSERT' AND NEW.stream_id IS NULL) OR (TG_OP='UPDATE' AND OLD.stream_id IS NOT DISTINCT FROM NEW.stream_id) THEN RETURN NEW; END IF;
    PERFORM 1 FROM buckets WHERE id=NEW.bucket_id FOR SHARE;
    UPDATE time_restore_items SET target_changed=TRUE WHERE target_key=NEW.object_key AND item_state IN ('add','replace','remove') AND plan_id IN (SELECT id FROM time_restore_plans WHERE target_bucket=NEW.bucket_id AND phase IN ('preview','running'));
    UPDATE bucket_time_windows SET last_us=GREATEST(last_us+1,(extract(epoch FROM clock_timestamp())*1000000)::bigint),seq=seq+1 WHERE bucket_id=NEW.bucket_id;
    IF FOUND THEN INSERT INTO object_time_points(bucket_id,object_key,seq,seen_us,stream_id) SELECT bucket_id,NEW.object_key,seq,last_us,NEW.stream_id FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id; END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION public.catalog_category(key text, mime text) RETURNS text
    LANGUAGE sql IMMUTABLE
    AS $_$
    SELECT CASE
        WHEN mime LIKE 'image/%' OR key ~* '\.(png|jpe?g|webp|gif|avif|svg|bmp|heic)$' THEN 'image'
        WHEN mime LIKE 'video/%' OR key ~* '\.(mp4|webm|mkv|mov|avi|m4v)$' THEN 'video'
        WHEN mime LIKE 'audio/%' OR key ~* '\.(mp3|ogg|opus|wav|flac|aac|m4a)$' THEN 'audio'
        WHEN mime IN ('application/zip','application/gzip','application/x-7z-compressed','application/x-tar') OR key ~* '\.(zip|gz|7z|rar|tar|zst)$' THEN 'archive'
        WHEN mime LIKE 'text/%' OR mime='application/pdf' OR key ~* '\.(pdf|txt|md|json|csv|html?|xml|docx?|xlsx?|pptx?)$' THEN 'document'
        ELSE 'other' END
$_$;

CREATE FUNCTION public.catalog_object() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE item streams;
BEGIN
    IF NEW.stream_id IS NULL THEN
        NEW.catalog_size:=NULL; NEW.catalog_modified:=NULL; NEW.catalog_type:=NULL;
        NEW.catalog_category:=NULL; NEW.catalog_public:=NULL;
    ELSE
        SELECT * INTO STRICT item FROM streams WHERE id=NEW.stream_id;
        NEW.catalog_size:=item.size;
        NEW.catalog_modified:=item.created_at;
        NEW.catalog_type:=coalesce(item.metadata->>'content_type','application/octet-stream');
        NEW.catalog_category:=catalog_category(NEW.object_key,NEW.catalog_type);
        NEW.catalog_public:=item.public_read;
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION public.catalog_stream() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE objects SET catalog_size=NEW.size,catalog_modified=NEW.created_at,
        catalog_type=coalesce(NEW.metadata->>'content_type','application/octet-stream'),
        catalog_category=catalog_category(object_key,coalesce(NEW.metadata->>'content_type','application/octet-stream')),
        catalog_public=NEW.public_read WHERE stream_id=NEW.id;
    RETURN NULL;
END $$;

CREATE FUNCTION public.charge_time_stream() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='INSERT' THEN PERFORM quota_adjust(NEW.bucket_id,NEW.bytes,0,0,0);
    ELSE PERFORM quota_adjust(OLD.bucket_id,-OLD.bytes,0,0,0); END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.clear_stream_write_lease() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.state <> 'writing' THEN
        DELETE FROM stream_leases
        WHERE stream_id = NEW.id AND lease_type = 'write';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.count_redundancy_changes() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        UPDATE redundancy_backlogs SET queued_keys=queued_keys+1 WHERE id=NEW.task_id;
    ELSE
        UPDATE redundancy_backlogs SET queued_keys=queued_keys-1 WHERE id=OLD.task_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.count_required_targets() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    delta INTEGER := 0;
BEGIN
    IF TG_OP<>'INSERT' AND OLD.synchronous AND OLD.state NOT IN ('pausing','paused','removing') THEN delta := delta-1; END IF;
    IF TG_OP<>'DELETE' AND NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing') THEN delta := delta+1; END IF;
    IF delta<>0 THEN
        UPDATE bucket_change_gates SET required_targets=required_targets+delta WHERE bucket_id=COALESCE(NEW.source_bucket,OLD.source_bucket);
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.domain_settings_revision() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE buckets SET settings_revision=settings_revision+1 WHERE id IN (NEW.bucket_id,OLD.bucket_id);
    RETURN NULL;
END $$;

CREATE FUNCTION public.enqueue_pack_extents() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM id FROM chunks WHERE id IN (SELECT chunk_id FROM changed) ORDER BY id FOR NO KEY UPDATE;
    UPDATE chunks SET reference_changed_at=now() WHERE id IN (SELECT chunk_id FROM changed);
    IF TG_OP='DELETE' THEN
        INSERT INTO pack_changes(pack_id,reason)
        SELECT DISTINCT c.pack_id,'reclaim' FROM changed e JOIN chunks c ON c.id=e.chunk_id
        WHERE c.pack_id IS NOT NULL
        ON CONFLICT(pack_id) DO UPDATE SET generation=pack_changes.generation+1,next_check_at=now(),reason='reclaim';
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.enqueue_pack_stream() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.state='ready' AND OLD.state IS DISTINCT FROM NEW.state THEN
        INSERT INTO pack_maintenance(stream_id)
        SELECT NEW.id
        WHERE NEW.stream_type='object'
          AND EXISTS(SELECT 1 FROM extents WHERE stream_id=NEW.id AND chunk_id IS NOT NULL OFFSET 1)
        ON CONFLICT(stream_id) DO UPDATE SET
            generation=pack_maintenance.generation+1,
            cursor=0,
            reason='pack',
            updated_at=now(),
            next_check_at=now();
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.invalidate_member_authorization() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE web_users SET authorization_revision=authorization_revision+1 WHERE id=COALESCE(NEW.user_id,OLD.user_id);
    RETURN NULL;
END $$;

CREATE FUNCTION public.invalidate_service_authorization() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE s3_credentials SET authorization_revision=authorization_revision+1 WHERE access_key_id=COALESCE(NEW.access_key,OLD.access_key);
    RETURN NULL;
END $$;

CREATE FUNCTION public.invalidate_token_authorization() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE api_tokens SET authorization_revision=authorization_revision+1 WHERE id=COALESCE(NEW.token_id,OLD.token_id);
    RETURN NULL;
END $$;

CREATE FUNCTION public.journal_bucket_drop() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.id FOR UPDATE)>0 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1,scanning=FALSE,scan_after=NULL,scan_until=NULL WHERE bucket_id=OLD.id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,generation,seq,operation)
            SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=journal_buckets.storage_id),bucket_id,generation,last_seq,'drop' FROM journal_buckets WHERE bucket_id=OLD.id;
    END IF;
    RETURN OLD;
END
$$;

CREATE FUNCTION public.journal_capture(p_bucket uuid, p_key text, p_stream uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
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

CREATE FUNCTION public.journal_object_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM journal_capture(OLD.bucket_id,OLD.object_key,NULL);
    ELSE
        PERFORM journal_capture(NEW.bucket_id,NEW.object_key,NEW.stream_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.journal_stream_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (OLD.payload_revision,OLD.metadata,OLD.checksums,OLD.etag,OLD.size)
        IS DISTINCT FROM (NEW.payload_revision,NEW.metadata,NEW.checksums,NEW.etag,NEW.size)
        AND EXISTS (SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id) THEN
        PERFORM journal_capture(NEW.bucket_id,NEW.object_key,NEW.id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.journal_time_insert_fn() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE journal SMALLINT;
BEGIN
    SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id FOR SHARE;
    IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',('~t/' || NEW.seq || '/' || NEW.object_key),NEW.stream_id,s.payload_revision,jsonb_build_object('size',COALESCE(s.size,0),'etag',COALESCE(s.etag,''),'metadata',COALESCE(s.metadata,'{}'::jsonb),'checksums',COALESCE(s.checksums,'{}'::jsonb),'payload',COALESCE(s.payload_type,'chunks'),'modified_us',NEW.seen_us,'history',jsonb_build_object('tick',NEW.seq,'time',NEW.seen_us,'marker',CASE WHEN NEW.stream_id IS NULL THEN 1 ELSE 0 END)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id LEFT JOIN streams s ON s.id=NEW.stream_id WHERE j.bucket_id=NEW.bucket_id;
    ELSIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id;
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.journal_time_remove_fn() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE journal SMALLINT;
BEGIN
    SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id FOR SHARE;
    IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'delete',('~t/' || OLD.seq || '/' || OLD.object_key),NULL,NULL,NULL,TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=OLD.bucket_id;
    ELSIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id;
    END IF;
    RETURN OLD;
END
$$;

CREATE FUNCTION public.journal_version_insert_fn() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE journal SMALLINT;
BEGIN
    SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id FOR SHARE;
    IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',('~h/' || NEW.version_id || '/' || NEW.object_key),NEW.stream_id,s.payload_revision,jsonb_build_object('size',COALESCE(s.size,0),'etag',COALESCE(s.etag,''),'metadata',COALESCE(s.metadata,'{}'::jsonb),'checksums',COALESCE(s.checksums,'{}'::jsonb),'payload',COALESCE(s.payload_type,'chunks'),'modified_us',NEW.modified_us,'history',jsonb_build_object('order',NEW.seq,'time',NEW.modified_us,'marker',CASE WHEN NEW.stream_id IS NULL THEN 1 ELSE 0 END)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id LEFT JOIN streams s ON s.id=NEW.stream_id WHERE j.bucket_id=NEW.bucket_id;
    ELSIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id;
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.journal_version_mode_fn() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE journal SMALLINT;
BEGIN
    SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=NEW.id FOR SHARE;
    IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put','~m',NULL,NULL,jsonb_build_object('size',0,'etag','','metadata','{}'::jsonb,'checksums','{}'::jsonb,'payload','chunks','modified_us',0,'history',jsonb_build_object('mode',NEW.version_mode)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=NEW.id;
    ELSIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.id;
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.journal_version_remove_fn() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE journal SMALLINT;
BEGIN
    SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id FOR SHARE;
    IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'delete',('~h/' || OLD.version_id || '/' || OLD.object_key),NULL,NULL,NULL,TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=OLD.bucket_id;
    ELSIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id;
    END IF;
    RETURN OLD;
END
$$;

CREATE FUNCTION public.lock_storage_discard_dependency(op uuid) RETURNS void
    LANGUAGE sql STRICT
    AS $$
    SELECT pg_advisory_xact_lock(hashtextextended('mokyu:discard:' || op::text,0))
$$;

CREATE FUNCTION public.mokyu_capture_change(bucket uuid, object_name text, version uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    readers integer;
    value jsonb;
BEGIN
    -- A shared gate covers the commit; activation and sealing hold it exclusively.
    SELECT subscribers INTO readers FROM bucket_change_gates WHERE bucket_id=bucket FOR SHARE;
    IF readers IS NULL OR readers=0 THEN
        RETURN;
    END IF;
    IF version IS NOT NULL THEN
        SELECT jsonb_build_object('metadata',metadata,'checksums',checksums,'public',public_read,
            'size',size,'etag',etag,'payload',payload_type) INTO STRICT value FROM streams WHERE id=version;
    END IF;
    INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
        SELECT task_id,object_name,version,value FROM transfer_subscriptions
        WHERE bucket_id=bucket AND active AND (
            scope->>'selection'='all'
            OR scope->>'selection'='prefix' AND left(object_name,char_length(scope->>'prefix'))=scope->>'prefix'
            OR scope->>'selection'='objects' AND scope->'keys' ? object_name)
        ON CONFLICT (task_id,object_key) DO UPDATE SET
            source_version=EXCLUDED.source_version,snapshot=EXCLUDED.snapshot,
            revision=transfer_changes.revision+1;
END
$$;

CREATE FUNCTION public.mokyu_capture_object() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    bucket uuid;
    object_name text;
    version uuid;
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.stream_id IS NULL THEN RETURN NULL; END IF;
        bucket:=OLD.bucket_id;
        object_name:=OLD.object_key;
    ELSE
        IF TG_OP='INSERT' AND NEW.stream_id IS NULL THEN RETURN NULL; END IF;
        IF TG_OP='UPDATE' AND OLD.stream_id IS NOT DISTINCT FROM NEW.stream_id THEN RETURN NULL; END IF;
        bucket:=NEW.bucket_id;
        object_name:=NEW.object_key;
        version:=NEW.stream_id;
    END IF;
    PERFORM mokyu_capture_change(bucket,object_name,version);
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_capture_stream() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id) THEN
        PERFORM mokyu_capture_change(NEW.bucket_id,NEW.object_key,NEW.id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_change_gate() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO bucket_change_gates(bucket_id) VALUES(NEW.id);
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_bucket() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM mokyu_notify_change('bucket',OLD.id);
    ELSIF OLD IS DISTINCT FROM NEW THEN
        PERFORM mokyu_notify_change('bucket',NEW.id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_change(change_scope text, resource uuid, object_name text DEFAULT ''::text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    event uuid;
BEGIN
    IF (SELECT deployment_mode FROM mokyu_meta WHERE singleton)='single_control' THEN
        PERFORM pg_advisory_xact_lock_shared(734922709851088);
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(hashtextextended(resource::text || object_name,0) & 1023)::smallint,c.generation,gen_random_uuid(),change_scope,resource,object_name
    FROM notification_consumers c WHERE c.expires_at>clock_timestamp() AND (change_scope='storage' OR c.role<>'worker')
    ON CONFLICT (node_id,slot) DO UPDATE SET scope=CASE WHEN node_notices.generation<>excluded.generation THEN excluded.scope
        WHEN node_notices.scope=excluded.scope AND node_notices.resource_id=excluded.resource_id AND node_notices.object_key=excluded.object_key THEN excluded.scope
        WHEN node_notices.scope IN ('object','bucket') AND excluded.scope IN ('object','bucket') AND node_notices.resource_id=excluded.resource_id THEN 'bucket'
        ELSE 'reset' END,
        generation=excluded.generation,event_id=excluded.event_id,resource_id=excluded.resource_id,object_key=excluded.object_key,retry_at=NULL;
        RETURN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM mokyu_meta WHERE singleton AND deployment_mode='cluster') THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(734922709851088);
    IF NOT EXISTS (SELECT 1 FROM notification_consumers c JOIN nodes n ON n.id=c.node_id
        WHERE n.enabled AND c.expires_at>clock_timestamp()
        AND (change_scope='storage' OR c.role<>'worker')) THEN
        RETURN;
    END IF;
    INSERT INTO notifications(scope,resource_id,object_key) VALUES(change_scope,resource,object_name)
        ON CONFLICT (transaction_id,scope,resource_id,object_key) DO NOTHING RETURNING id INTO event;
    IF event IS NULL THEN
        RETURN;
    END IF;
    INSERT INTO notification_targets(notification_id,node_id,generation)
        SELECT event,c.node_id,c.generation FROM notification_consumers c JOIN nodes n ON n.id=c.node_id
        WHERE n.enabled AND c.expires_at>clock_timestamp()
        AND (change_scope='storage' OR c.role<>'worker');
    PERFORM pg_notify('mokyu_notifications','changed');
END
$$;

CREATE FUNCTION public.mokyu_notify_domain() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        PERFORM mokyu_notify_change('bucket',OLD.bucket_id);
    END IF;
    IF TG_OP<>'DELETE' THEN
        PERFORM mokyu_notify_change('bucket',NEW.bucket_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_health() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (to_jsonb(OLD)->'quarantine_revision') IS DISTINCT FROM (to_jsonb(NEW)->'quarantine_revision')
        OR OLD.quarantine_code IS DISTINCT FROM NEW.quarantine_code THEN
        PERFORM mokyu_notify_change('storage',NEW.storage_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_object() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.stream_id IS NOT NULL THEN
            PERFORM mokyu_notify_change('object',OLD.bucket_id,OLD.object_key);
        END IF;
    ELSIF TG_OP='INSERT' THEN
        IF NEW.stream_id IS NOT NULL THEN
            PERFORM mokyu_notify_change('object',NEW.bucket_id,NEW.object_key);
        END IF;
    ELSIF OLD.stream_id IS DISTINCT FROM NEW.stream_id THEN
        PERFORM mokyu_notify_change('object',NEW.bucket_id,NEW.object_key);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_storage() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    previous jsonb;
    current jsonb;
    resource uuid;
BEGIN
    previous:=to_jsonb(OLD);
    current:=to_jsonb(NEW);
    IF TG_OP='DELETE' OR previous IS DISTINCT FROM current THEN
        resource:=COALESCE((previous->>'storage_id')::uuid,(previous->>'id')::uuid);
        PERFORM mokyu_notify_change('storage',resource);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_stream() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.stream_type='object' AND NEW.state='ready'
        AND EXISTS (SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id)
        AND (OLD.public_read,OLD.metadata,OLD.etag,OLD.size,OLD.payload_revision)
            IS DISTINCT FROM (NEW.public_read,NEW.metadata,NEW.etag,NEW.size,NEW.payload_revision) THEN
        PERFORM mokyu_notify_change('object',NEW.bucket_id,NEW.object_key);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.mokyu_notify_tier() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM mokyu_notify_change('storage',OLD.home_storage);
    ELSIF TG_OP='INSERT' OR OLD.generation IS DISTINCT FROM NEW.generation THEN
        PERFORM mokyu_notify_change('storage',NEW.home_storage);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION public.notify_multipart_tail() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_notify('mokyu_tasks','work:'||NEW.node_id::text);
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.notify_node_handoff() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_notify('mokyu_tasks','node-state');
    PERFORM pg_notify('mokyu_tasks','work:'||NEW.node_id::text);
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.prevent_bucket_store_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.storage_id IS DISTINCT FROM OLD.storage_id THEN
        RAISE EXCEPTION 'bucket storage is immutable';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.quota_adjust(b uuid, used_delta bigint, reserved_delta bigint, inflight_delta bigint, objects_delta bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE p uuid; q quota_scopes;
BEGIN
    p := quota_lock(b);
    FOR q IN SELECT * FROM quota_scopes WHERE (scope='project' AND scope_id=p) OR (scope='bucket' AND scope_id=b) LOOP
        IF (used_delta+reserved_delta>0 AND q.logical_bytes_limit IS NOT NULL AND q.used_bytes+q.reserved_bytes+used_delta+reserved_delta>q.logical_bytes_limit)
          OR (inflight_delta>0 AND q.inflight_bytes_limit IS NOT NULL AND q.inflight_bytes+inflight_delta>q.inflight_bytes_limit) THEN
            RAISE EXCEPTION 'storage quota exceeded' USING ERRCODE='MKQ01';
        END IF;
    END LOOP;
    UPDATE quota_scopes SET used_bytes=used_bytes+used_delta,reserved_bytes=reserved_bytes+reserved_delta,
        inflight_bytes=inflight_bytes+inflight_delta,object_count=object_count+objects_delta
    WHERE (scope='project' AND scope_id=p) OR (scope='bucket' AND scope_id=b);
END $$;

CREATE FUNCTION public.quota_bucket() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE q quota_scopes; p uuid; source quota_scopes;
BEGIN
    IF TG_OP='UPDATE' THEN
        IF OLD.project_id<>NEW.project_id THEN
            PERFORM 1 FROM quota_scopes WHERE scope='project' AND scope_id IN (OLD.project_id,NEW.project_id) ORDER BY scope_id FOR UPDATE;
            SELECT * INTO STRICT source FROM quota_scopes WHERE scope='bucket' AND scope_id=NEW.id FOR UPDATE;
            IF source.reserved_bytes<>0 OR source.inflight_bytes<>0 THEN RAISE EXCEPTION 'wait for bucket uploads to drain' USING ERRCODE='MKQ02'; END IF;
            SELECT * INTO STRICT q FROM quota_scopes WHERE scope='project' AND scope_id=NEW.project_id;
            IF (q.bucket_count_limit IS NOT NULL AND q.bucket_count>=q.bucket_count_limit) OR
               (source.used_bytes>0 AND q.logical_bytes_limit IS NOT NULL AND source.used_bytes>greatest(q.logical_bytes_limit-q.used_bytes-q.reserved_bytes,0)) THEN
                RAISE EXCEPTION 'storage quota exceeded' USING ERRCODE='MKQ01';
            END IF;
            UPDATE quota_scopes SET bucket_count=bucket_count-1,used_bytes=used_bytes-source.used_bytes,object_count=object_count-source.object_count
            WHERE scope='project' AND scope_id=OLD.project_id;
            UPDATE quota_scopes SET bucket_count=bucket_count+1,used_bytes=used_bytes+source.used_bytes,object_count=object_count+source.object_count
            WHERE scope='project' AND scope_id=NEW.project_id;
        END IF;
        RETURN NULL;
    END IF;
    p:=coalesce(NEW.project_id,OLD.project_id);
    SELECT * INTO STRICT q FROM quota_scopes WHERE scope='project' AND scope_id=p FOR UPDATE;
    IF TG_OP='INSERT' THEN
        IF q.bucket_count_limit IS NOT NULL AND q.bucket_count>=q.bucket_count_limit THEN RAISE EXCEPTION 'storage quota exceeded' USING ERRCODE='MKQ01'; END IF;
        UPDATE quota_scopes SET bucket_count=bucket_count+1 WHERE scope='project' AND scope_id=p;
        INSERT INTO quota_scopes(scope,scope_id) VALUES('bucket',NEW.id);
    ELSE
        UPDATE quota_scopes SET bucket_count=bucket_count-1 WHERE scope='project' AND scope_id=p;
        DELETE FROM quota_scopes WHERE scope='bucket' AND scope_id=OLD.id;
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.quota_change(owner uuid, logical bigint, inflight bigint, credit bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE r quota_reservations;
BEGIN
    SELECT * INTO STRICT r FROM quota_reservations WHERE id=owner;
    PERFORM quota_adjust(r.bucket_id,0,greatest(logical-credit,0)-greatest(r.logical_bytes-r.credit_bytes,0),inflight-r.inflight_bytes,0);
    UPDATE quota_reservations SET logical_bytes=logical,inflight_bytes=inflight,credit_bytes=credit WHERE id=owner;
END $$;

CREATE FUNCTION public.quota_drop(owner uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE r quota_reservations;
BEGIN
    SELECT * INTO r FROM quota_reservations WHERE id=owner;
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM quota_change(owner,0,0,0);
    DELETE FROM quota_reservations WHERE id=owner;
END $$;

CREATE FUNCTION public.quota_forget_write(s uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE w quota_writes; r quota_reservations;
BEGIN
    SELECT * INTO w FROM quota_writes WHERE stream_id=s;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT * INTO STRICT r FROM quota_reservations WHERE id=w.reservation_id;
    IF r.stream_id IS NOT NULL THEN
        PERFORM quota_drop(r.id);
    ELSE
        PERFORM quota_change(r.id,r.logical_bytes-w.contribution_bytes,r.inflight_bytes-w.allocated_bytes,r.credit_bytes);
        DELETE FROM quota_writes WHERE stream_id=s;
        IF r.closed AND NOT EXISTS(SELECT 1 FROM quota_writes WHERE reservation_id=r.id) THEN PERFORM quota_drop(r.id); END IF;
    END IF;
END $$;

CREATE FUNCTION public.quota_lock(b uuid) RETURNS uuid
    LANGUAGE plpgsql
    AS $$
DECLARE p uuid;
BEGIN
    SELECT project_id INTO STRICT p FROM buckets WHERE id=b FOR SHARE;
    PERFORM 1 FROM quota_scopes WHERE scope='project' AND scope_id=p FOR UPDATE;
    PERFORM 1 FROM quota_scopes WHERE scope='bucket' AND scope_id=b FOR UPDATE;
    RETURN p;
END $$;

CREATE FUNCTION public.quota_object() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE b uuid; k text; before_id uuid; after_id uuid; before_size bigint:=0; after_size bigint:=0;
    r quota_reservations; freed bigint:=0; inflight bigint:=0; credits bigint:=0; pending bigint:=0;
BEGIN
    b:=coalesce(NEW.bucket_id,OLD.bucket_id); k:=coalesce(NEW.object_key,OLD.object_key);
    PERFORM quota_lock(b);
    before_id:=OLD.stream_id; after_id:=NEW.stream_id;
    IF before_id IS DISTINCT FROM after_id THEN
        IF before_id IS NOT NULL THEN SELECT size INTO STRICT before_size FROM streams WHERE id=before_id; END IF;
        IF after_id IS NOT NULL THEN SELECT size INTO STRICT after_size FROM streams WHERE id=after_id; END IF;
        SELECT * INTO r FROM quota_reservations WHERE stream_id=after_id OR result_stream_id=after_id;
        IF FOUND THEN
            freed:=greatest(r.logical_bytes-r.credit_bytes,0); inflight:=r.inflight_bytes;
            IF r.upload_id IS NOT NULL THEN
                SELECT coalesce(sum(allocated_bytes),0) INTO pending FROM quota_writes WHERE reservation_id=r.id;
            END IF;
            IF pending=0 THEN DELETE FROM quota_reservations WHERE id=r.id;
            ELSE
                UPDATE quota_writes SET contribution_bytes=0 WHERE reservation_id=r.id;
                UPDATE quota_reservations SET logical_bytes=0,inflight_bytes=pending,credit_bytes=0,replaced_stream_id=NULL,closed=true,result_stream_id=NULL WHERE id=r.id;
                inflight:=inflight-pending;
            END IF;
        END IF;
        SELECT coalesce(sum(greatest(logical_bytes,0)-greatest(logical_bytes-credit_bytes,0)),0) INTO credits
        FROM quota_reservations WHERE bucket_id=b AND object_key=k AND replaced_stream_id=before_id;
        UPDATE quota_reservations SET credit_bytes=0,replaced_stream_id=NULL WHERE bucket_id=b AND object_key=k AND replaced_stream_id=before_id;
        PERFORM quota_adjust(b,CASE WHEN (SELECT version_mode FROM buckets WHERE id=b)>0 THEN 0 ELSE after_size-before_size END,credits-freed,-inflight,(after_id IS NOT NULL)::int-(before_id IS NOT NULL)::int);
    END IF;
    IF TG_OP='UPDATE' AND OLD.write_token<>NEW.write_token THEN
        SELECT * INTO r FROM quota_reservations WHERE stream_id=OLD.write_token;
        IF FOUND THEN
            PERFORM quota_change(r.id,0,r.inflight_bytes,0);
            UPDATE quota_reservations SET replaced_stream_id=NULL WHERE id=r.id;
            UPDATE quota_writes SET contribution_bytes=0 WHERE reservation_id=r.id;
        END IF;
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.quota_part() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE u uuid; b uuid; r quota_reservations; w quota_writes; size bigint:=0;
BEGIN
    u:=coalesce(NEW.upload_id,OLD.upload_id);
    SELECT bucket_id INTO b FROM uploads WHERE id=u;
    IF b IS NULL THEN RETURN coalesce(NEW,OLD); END IF;
    PERFORM quota_lock(b);
    SELECT * INTO r FROM quota_reservations WHERE id=u;
    IF NOT FOUND OR r.closed THEN RETURN coalesce(NEW,OLD); END IF;
    IF TG_OP='UPDATE' AND OLD.write_token<>NEW.write_token THEN
        SELECT * INTO w FROM quota_writes WHERE stream_id=OLD.write_token;
        IF FOUND THEN
            PERFORM quota_change(u,r.logical_bytes-w.contribution_bytes,r.inflight_bytes,r.credit_bytes);
            UPDATE quota_writes SET contribution_bytes=0 WHERE stream_id=OLD.write_token;
            r.logical_bytes:=r.logical_bytes-w.contribution_bytes;
        END IF;
    END IF;
    IF OLD.stream_id IS DISTINCT FROM NEW.stream_id THEN
        IF NEW.stream_id IS NOT NULL THEN
            SELECT s.size INTO STRICT size FROM streams s WHERE s.id=NEW.stream_id;
            SELECT * INTO STRICT w FROM quota_writes WHERE stream_id=NEW.stream_id;
            IF w.allocated_bytes<size THEN RAISE EXCEPTION 'part is not reserved'; END IF;
            PERFORM quota_change(u,r.logical_bytes+size-coalesce(OLD.quota_size,0)-w.contribution_bytes,r.inflight_bytes+size-coalesce(OLD.quota_size,0)-w.allocated_bytes,r.credit_bytes);
            DELETE FROM quota_writes WHERE stream_id=NEW.stream_id;
            NEW.quota_size:=size;
        ELSE
            PERFORM quota_change(u,r.logical_bytes-OLD.quota_size,r.inflight_bytes-OLD.quota_size,r.credit_bytes);
        END IF;
    END IF;
    RETURN coalesce(NEW,OLD);
END $$;

CREATE FUNCTION public.quota_project() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='INSERT' THEN INSERT INTO quota_scopes(scope,scope_id) VALUES('project',NEW.id);
    ELSE DELETE FROM quota_scopes WHERE scope='project' AND scope_id=OLD.id; END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.quota_reserve(s uuid, required bigint, padding boolean, upload uuid, part integer) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE info streams; owner uuid; r quota_reservations; w quota_writes; old_id uuid; old_size bigint;
    accepted bigint:=0; target bigint; delta bigint; available bigint; q quota_scopes; project uuid;
BEGIN
    IF required<0 THEN RAISE EXCEPTION 'negative reservation'; END IF;
    IF upload IS NOT NULL THEN PERFORM 1 FROM uploads WHERE id=upload FOR SHARE; END IF;
    -- Keep cancellation cleanup from abandoning this stream before its reservation exists.
    SELECT * INTO STRICT info FROM streams WHERE id=s FOR SHARE;
    project:=quota_lock(info.bucket_id);
    IF info.state<>'writing' OR (upload IS NULL AND NOT EXISTS(SELECT 1 FROM objects WHERE bucket_id=info.bucket_id AND object_key=info.object_key AND write_token=s))
      OR (upload IS NOT NULL AND NOT EXISTS(SELECT 1 FROM parts p JOIN uploads u ON u.id=p.upload_id WHERE p.upload_id=upload AND p.part_number=part AND p.write_token=s AND u.state='active')) THEN
        RAISE EXCEPTION 'write was superseded' USING ERRCODE='MKQ02';
    END IF;
    owner:=coalesce(upload,s);
    IF NOT EXISTS(SELECT 1 FROM quota_reservations WHERE id=owner) THEN
        SELECT o.stream_id,st.size INTO old_id,old_size FROM objects o JOIN streams st ON st.id=o.stream_id WHERE o.bucket_id=info.bucket_id AND o.object_key=info.object_key;
        IF old_id IS NOT NULL AND EXISTS(SELECT 1 FROM object_time_points WHERE bucket_id=info.bucket_id AND stream_id=old_id) THEN old_id:=NULL; END IF;
        IF old_id IS NOT NULL AND EXISTS(SELECT 1 FROM object_versions v JOIN buckets b ON b.id=v.bucket_id WHERE v.stream_id=old_id AND (b.version_mode=1 OR v.version_id<>'null')) THEN old_id:=NULL; END IF;
        IF old_id IS NOT NULL AND EXISTS(SELECT 1 FROM quota_reservations WHERE bucket_id=info.bucket_id AND object_key=info.object_key AND replaced_stream_id=old_id) THEN old_id:=NULL; END IF;
        INSERT INTO quota_reservations(id,bucket_id,object_key,stream_id,upload_id,replaced_stream_id,credit_bytes)
        VALUES(owner,info.bucket_id,info.object_key,CASE WHEN upload IS NULL THEN s END,upload,old_id,CASE WHEN old_id IS NULL THEN 0 ELSE old_size END);
    END IF;
    SELECT * INTO STRICT r FROM quota_reservations WHERE id=owner;
    INSERT INTO quota_writes(stream_id,reservation_id) VALUES(s,owner) ON CONFLICT DO NOTHING;
    SELECT * INTO STRICT w FROM quota_writes WHERE stream_id=s;
    IF upload IS NOT NULL THEN SELECT quota_size INTO STRICT accepted FROM parts WHERE upload_id=upload AND part_number=part; END IF;
    target:=required;
    IF padding AND required>w.allocated_bytes THEN
        target:=((required-1)/4194304+1)*4194304;
        available:=target-w.allocated_bytes;
        FOR q IN SELECT * FROM quota_scopes WHERE (scope='project' AND scope_id=project) OR (scope='bucket' AND scope_id=info.bucket_id) LOOP
            IF q.logical_bytes_limit IS NOT NULL THEN available:=least(available,greatest(q.logical_bytes_limit-q.used_bytes-q.reserved_bytes,0)+greatest(r.credit_bytes-r.logical_bytes,0)+greatest(accepted-w.allocated_bytes,0)); END IF;
            IF q.inflight_bytes_limit IS NOT NULL THEN available:=least(available,greatest(q.inflight_bytes_limit-q.inflight_bytes,0)); END IF;
        END LOOP;
        target:=greatest(required,least(target,w.allocated_bytes+available));
    END IF;
    delta:=greatest(target-accepted,0)-w.contribution_bytes;
    PERFORM quota_change(owner,r.logical_bytes+delta,r.inflight_bytes+target-w.allocated_bytes,r.credit_bytes);
    UPDATE quota_writes SET allocated_bytes=target,contribution_bytes=greatest(target-accepted,0) WHERE stream_id=s;
    RETURN target;
END $$;

CREATE FUNCTION public.quota_stream_end() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF EXISTS(SELECT 1 FROM quota_writes WHERE stream_id=OLD.id) THEN PERFORM quota_lock(OLD.bucket_id); PERFORM quota_forget_write(OLD.id); END IF;
        RETURN OLD;
    END IF;
    IF NEW.state IN ('retired','abandoned') AND OLD.state<>NEW.state AND EXISTS(SELECT 1 FROM quota_writes WHERE stream_id=NEW.id) THEN
        PERFORM quota_lock(NEW.bucket_id); PERFORM quota_forget_write(NEW.id);
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.quota_upload_end() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE r quota_reservations; pending bigint;
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM quota_lock(OLD.bucket_id); PERFORM quota_drop(OLD.id); RETURN OLD;
    END IF;
    IF NEW.state IN ('completed','aborted') AND OLD.state<>NEW.state THEN
        PERFORM quota_lock(NEW.bucket_id);
        SELECT * INTO r FROM quota_reservations WHERE id=NEW.id;
        IF FOUND AND NOT r.closed THEN
            SELECT coalesce(sum(allocated_bytes),0) INTO pending FROM quota_writes WHERE reservation_id=r.id;
            PERFORM quota_change(r.id,0,pending,0);
            UPDATE quota_writes SET contribution_bytes=0 WHERE reservation_id=r.id;
            UPDATE quota_reservations SET closed=true,replaced_stream_id=NULL,result_stream_id=NULL WHERE id=r.id;
            IF pending=0 THEN DELETE FROM quota_reservations WHERE id=r.id; END IF;
        END IF;
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.quota_version() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE b uuid; s uuid; delta bigint;
BEGIN
    IF TG_OP='INSERT' THEN b:=NEW.bucket_id; s:=NEW.stream_id; ELSE b:=OLD.bucket_id; s:=OLD.stream_id; END IF;
    IF s IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=b)>0 THEN
        SELECT size INTO STRICT delta FROM streams WHERE id=s;
        PERFORM quota_adjust(b,CASE WHEN TG_OP='INSERT' THEN delta ELSE -delta END,0,0,0);
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.refresh_encoding_fingerprint() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    p storage_profiles;
BEGIN
    SELECT * INTO p FROM storage_profiles WHERE storage_id = NEW.storage_id;
    NEW.encoding_fingerprint := digest(
        concat_ws(':',
            NEW.block_key_id::text,
            NEW.encryption_algorithm,
            NEW.standalone_compressed::text,
            coalesce(p.compression_enabled::text, ''),
            coalesce(p.compression_strategy, ''),
            coalesce(p.compression_level::text, ''),
            coalesce(p.compression_sample_level::text, ''),
            coalesce(p.compression_min_savings_percent::text, ''),
            coalesce(p.compression_min_savings_bytes::text, ''),
            'standalone'),
        'sha256');
    RETURN NEW;
END
$$;

CREATE FUNCTION public.refresh_pack_fingerprint() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    p storage_profiles;
BEGIN
    SELECT * INTO p FROM storage_profiles WHERE storage_id = NEW.storage_id;
    NEW.pack_fingerprint := digest(
        concat_ws(':',
            NEW.block_key_id::text,
            NEW.encryption_algorithm,
            NEW.pack_compressed::text,
            NEW.member_count::text,
            coalesce(p.compression_enabled::text, ''),
            coalesce(p.compression_strategy, ''),
            coalesce(p.compression_level::text, ''),
            coalesce(p.compression_sample_level::text, ''),
            coalesce(p.compression_min_savings_percent::text, ''),
            coalesce(p.compression_min_savings_bytes::text, ''),
            coalesce(p.pack_max_size, ''),
            'pack'),
        'sha256');
    RETURN NEW;
END
$$;

CREATE FUNCTION public.refresh_storage_discard_dependencies() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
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

CREATE FUNCTION public.retain_time_stream() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_TABLE_NAME='objects' THEN INSERT INTO time_retained_streams(bucket_id,stream_id,bytes) SELECT OLD.bucket_id,OLD.stream_id,s.size FROM streams s WHERE s.id=OLD.stream_id AND OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)=0 AND EXISTS(SELECT 1 FROM object_time_points t WHERE t.bucket_id=OLD.bucket_id AND t.stream_id=OLD.stream_id) ON CONFLICT DO NOTHING; ELSE INSERT INTO time_retained_streams(bucket_id,stream_id,bytes) SELECT OLD.bucket_id,OLD.stream_id,s.size FROM streams s WHERE s.id=OLD.stream_id AND OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)>0 AND EXISTS(SELECT 1 FROM object_time_points t WHERE t.bucket_id=OLD.bucket_id AND t.stream_id=OLD.stream_id) AND NOT EXISTS(SELECT 1 FROM object_versions v WHERE v.bucket_id=OLD.bucket_id AND v.stream_id=OLD.stream_id) ON CONFLICT DO NOTHING; END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION public.set_storage_discard_dependency() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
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

CREATE FUNCTION public.storage_discard_dependency(target uuid, saved jsonb) RETURNS uuid
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE WHEN target=(saved #>> '{header,media}')::uuid THEN target
        ELSE coalesce((SELECT w.media_id FROM storage_discard_witness(target,saved) w),target) END
$$;

CREATE FUNCTION public.storage_discard_witness(target uuid, saved jsonb) RETURNS TABLE(backup_id uuid, media_id uuid, receipt jsonb, verified_at bigint)
    LANGUAGE sql STABLE
    AS $$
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

CREATE FUNCTION public.validate_pack_member_binding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    pack_storage uuid;
    chunk_storage uuid;
BEGIN
    SELECT storage_id INTO pack_storage FROM packs WHERE id = NEW.pack_id;
    SELECT storage_id INTO chunk_storage FROM chunks WHERE id = NEW.chunk_id;
    IF pack_storage IS NULL OR chunk_storage IS NULL OR pack_storage IS DISTINCT FROM chunk_storage THEN
        RAISE EXCEPTION 'pack member storage binding does not match its pack';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.validate_storage_binding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    expected uuid;
BEGIN
    SELECT storage_id INTO expected FROM chunks WHERE id = NEW.chunk_id;
    IF expected IS NULL OR NEW.storage_id IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'storage binding does not match its parent';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.validate_store_current_key() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.block_key_id IS NOT NULL THEN
        PERFORM id FROM managed_keys WHERE id = NEW.block_key_id FOR SHARE;
    END IF;
    IF NEW.block_key_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM managed_keys
        WHERE id = NEW.block_key_id AND purpose = 'block' AND revoked_at IS NULL
    ) THEN
        RAISE EXCEPTION 'storage block key must be an active block key';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION public.version_write_receipt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO object_write_receipts(stream_id,version_id) VALUES(NEW.stream_id,NEW.version_id) ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;

CREATE TABLE public.api_tokens (
    id uuid DEFAULT uuidv7() NOT NULL,
    user_id uuid NOT NULL,
    label text NOT NULL,
    token_hash bytea NOT NULL,
    prefix text NOT NULL,
    system boolean DEFAULT false NOT NULL,
    auth_revision bigint NOT NULL,
    authorization_revision bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone,
    last_used_at timestamp with time zone,
    revoked_at timestamp with time zone,
    CONSTRAINT api_tokens_label_check CHECK (((octet_length(label) >= 1) AND (octet_length(label) <= 128))),
    CONSTRAINT api_tokens_token_hash_check CHECK ((octet_length(token_hash) = 32))
);

CREATE TABLE public.audit_events (
    id uuid DEFAULT uuidv7() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    actor_id uuid,
    actor_label text NOT NULL,
    token_id uuid,
    source text NOT NULL,
    action text NOT NULL,
    target text DEFAULT ''::text NOT NULL,
    project_id uuid,
    bucket_id uuid,
    outcome text DEFAULT 'unknown'::text NOT NULL,
    request_id text,
    http_status integer,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT audit_events_outcome_check CHECK ((outcome = ANY (ARRAY['unknown'::text, 'succeeded'::text, 'failed'::text, 'partial'::text]))),
    CONSTRAINT audit_events_source_check CHECK ((source = ANY (ARRAY['web'::text, 'token'::text, 'cli'::text, 's3'::text])))
);

CREATE TABLE public.bucket_change_gates (
    bucket_id uuid NOT NULL,
    subscribers integer DEFAULT 0 NOT NULL,
    managed integer DEFAULT 0 NOT NULL,
    required_targets integer DEFAULT 0 NOT NULL,
    journal_mode smallint DEFAULT 0 NOT NULL,
    CONSTRAINT bucket_change_gates_journal_mode_check CHECK ((journal_mode = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT bucket_change_gates_managed_check CHECK ((managed >= 0)),
    CONSTRAINT bucket_change_gates_required_targets_check CHECK ((required_targets >= 0)),
    CONSTRAINT bucket_change_gates_subscribers_check CHECK ((subscribers >= 0))
);

CREATE TABLE public.bucket_domains (
    host text CONSTRAINT domains_host_not_null NOT NULL,
    bucket_id uuid CONSTRAINT domains_bucket_id_not_null NOT NULL
);

CREATE TABLE public.bucket_mirroring (
    bucket_id uuid NOT NULL,
    revision bigint NOT NULL,
    enabled boolean DEFAULT false NOT NULL,
    config_encrypted bytea NOT NULL,
    authority jsonb,
    CONSTRAINT bucket_mirroring_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.bucket_tiering (
    bucket_id uuid NOT NULL,
    hot_storage uuid NOT NULL,
    cold_storage uuid NOT NULL,
    cold_domain bytea NOT NULL,
    cold_space text NOT NULL COLLATE pg_catalog."C",
    policy jsonb NOT NULL,
    revision bigint NOT NULL,
    state text NOT NULL,
    observed_since timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT bucket_tiering_check CHECK ((hot_storage <> cold_storage)),
    CONSTRAINT bucket_tiering_revision_check CHECK ((revision > 0)),
    CONSTRAINT bucket_tiering_state_check CHECK ((state = ANY (ARRAY['active'::text, 'paused'::text, 'draining'::text])))
);

CREATE TABLE public.bucket_time_windows (
    bucket_id uuid NOT NULL,
    seconds bigint NOT NULL,
    gaps text NOT NULL,
    floor_us bigint NOT NULL,
    last_us bigint NOT NULL,
    seq bigint NOT NULL,
    CONSTRAINT bucket_time_windows_seconds_check CHECK ((seconds > 0))
);

CREATE TABLE public.buckets (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL COLLATE pg_catalog."C",
    state text DEFAULT 'active'::text NOT NULL,
    cors jsonb DEFAULT '[]'::jsonb NOT NULL,
    website_enabled boolean DEFAULT false NOT NULL,
    index_document text DEFAULT 'index.html'::text NOT NULL,
    error_document text DEFAULT '404.html'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    project_id uuid DEFAULT '00000000-0000-0000-0000-000000000001'::uuid NOT NULL,
    settings_revision bigint DEFAULT 0 NOT NULL,
    uploads_paused boolean DEFAULT false NOT NULL,
    public_base_url text DEFAULT ''::text NOT NULL,
    storage_id uuid CONSTRAINT buckets_storage_target_id_not_null NOT NULL,
    image_revision bigint DEFAULT 0 NOT NULL,
    image_families bigint DEFAULT 0 NOT NULL,
    image_policy text,
    image_import_token character varying(64),
    version_mode smallint DEFAULT 0 NOT NULL,
    CONSTRAINT buckets_state_check CHECK ((state = ANY (ARRAY['active'::text, 'purging'::text]))),
    CONSTRAINT buckets_version_mode_check CHECK ((version_mode = ANY (ARRAY[0, 1, 2])))
);

CREATE TABLE public.cache_pins (
    chunk_id uuid NOT NULL,
    pin_type text NOT NULL,
    owner_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cache_pins_pin_type_check CHECK ((pin_type = ANY (ARRAY['upload'::text, 'pack'::text])))
);

CREATE TABLE public.chunk_access_stats (
    chunk_id uuid NOT NULL,
    reads bigint DEFAULT 0 NOT NULL,
    range_reads bigint DEFAULT 0 NOT NULL,
    bytes bigint DEFAULT 0 NOT NULL,
    last_read_at timestamp with time zone NOT NULL
);

CREATE TABLE public.chunk_access_windows (
    chunk_id uuid NOT NULL,
    window_start timestamp with time zone NOT NULL,
    reads bigint DEFAULT 0 NOT NULL,
    range_reads bigint DEFAULT 0 NOT NULL,
    bytes bigint DEFAULT 0 NOT NULL,
    range_origin_reads bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.chunk_encodings (
    encoding_id uuid DEFAULT uuidv7() CONSTRAINT chunk_locations_id_not_null NOT NULL,
    chunk_id uuid CONSTRAINT chunk_locations_chunk_id_not_null NOT NULL,
    standalone_size integer,
    standalone_compressed boolean CONSTRAINT chunk_locations_compressed_not_null NOT NULL,
    nonce bytea,
    state text CONSTRAINT chunk_locations_state_not_null NOT NULL,
    created_at timestamp with time zone CONSTRAINT chunk_locations_created_at_not_null NOT NULL,
    unreferenced_at timestamp with time zone,
    deleted_at timestamp with time zone,
    owner_task uuid,
    encryption_algorithm text CONSTRAINT chunk_locations_algorithm_not_null NOT NULL,
    stored_at timestamp with time zone,
    storage_id uuid CONSTRAINT chunk_locations_storage_target_id_not_null NOT NULL,
    block_key_id uuid,
    encoding_fingerprint bytea NOT NULL,
    quarantined_at timestamp with time zone,
    quarantine_code text,
    quarantine_revision bigint DEFAULT 0 NOT NULL,
    owner_stream uuid,
    recovery_pending boolean DEFAULT false NOT NULL,
    nonce_id bigint,
    sync_pending boolean DEFAULT false NOT NULL,
    boot_id uuid,
    gc_retry_at timestamp with time zone,
    CONSTRAINT chunk_encodings_block_key_check CHECK ((((encryption_algorithm = 'none'::text) AND (block_key_id IS NULL)) OR ((encryption_algorithm <> 'none'::text) AND (block_key_id IS NOT NULL)))),
    CONSTRAINT chunk_encodings_check CHECK (((boot_id IS NULL) OR sync_pending)),
    CONSTRAINT chunk_encodings_fingerprint_size CHECK ((octet_length(encoding_fingerprint) = 32)),
    CONSTRAINT chunk_encodings_nonce_id CHECK ((((encryption_algorithm = 'none'::text) AND (nonce_id IS NULL) AND (nonce IS NULL) AND (block_key_id IS NULL)) OR ((encryption_algorithm <> 'none'::text) AND (block_key_id IS NOT NULL) AND (((nonce IS NULL) AND (nonce_id IS NULL) AND (state <> 'ready'::text)) OR ((nonce IS NOT NULL) AND (nonce_id IS NOT NULL) AND (nonce_id > 0)))))),
    CONSTRAINT chunk_locations_algorithm_check CHECK ((encryption_algorithm = ANY (ARRAY['none'::text, 'aes-256-gcm'::text, 'chacha20-poly1305'::text]))),
    CONSTRAINT chunk_locations_state_check CHECK ((state = ANY (ARRAY['uploading'::text, 'ready'::text, 'retired'::text, 'deleting'::text, 'deleted'::text]))),
    CONSTRAINT encodings_owner_exclusive CHECK (((owner_task IS NULL) OR (owner_stream IS NULL))),
    CONSTRAINT encodings_quarantine CHECK (((quarantined_at IS NULL) = (quarantine_code IS NULL))),
    CONSTRAINT encodings_quarantine_revision CHECK ((quarantine_revision >= 0))
);

CREATE TABLE public.chunks (
    id uuid DEFAULT uuidv7() NOT NULL,
    owner_stream uuid,
    hash bytea NOT NULL,
    raw_size integer NOT NULL,
    standalone_size integer,
    encryption_algorithm text CONSTRAINT chunks_algorithm_not_null NOT NULL,
    standalone_compressed boolean DEFAULT false CONSTRAINT chunks_compressed_not_null NOT NULL,
    nonce bytea,
    format integer DEFAULT 2 NOT NULL,
    state text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    unreferenced_at timestamp with time zone,
    deleted_at timestamp with time zone,
    current_encoding_id uuid DEFAULT uuidv7() CONSTRAINT chunks_encoding_id_not_null NOT NULL,
    pack_id uuid,
    reference_changed_at timestamp with time zone DEFAULT now() NOT NULL,
    split_at timestamp with time zone,
    range_split_at timestamp with time zone,
    repack_after timestamp with time zone,
    storage_id uuid CONSTRAINT chunks_storage_target_id_not_null NOT NULL,
    block_key_id uuid,
    CONSTRAINT chunks_algorithm_check CHECK ((encryption_algorithm = ANY (ARRAY['none'::text, 'aes-256-gcm'::text, 'chacha20-poly1305'::text]))),
    CONSTRAINT chunks_block_key_check CHECK ((((encryption_algorithm = 'none'::text) AND (block_key_id IS NULL)) OR ((encryption_algorithm <> 'none'::text) AND (block_key_id IS NOT NULL)))),
    CONSTRAINT chunks_format_check CHECK ((format = 2)),
    CONSTRAINT chunks_hash_check CHECK ((octet_length(hash) = 32)),
    CONSTRAINT chunks_raw_size_check CHECK (((raw_size >= 1) AND (raw_size <= 4194304))),
    CONSTRAINT chunks_state_check CHECK ((state = ANY (ARRAY['preparing'::text, 'uploading'::text, 'ready'::text, 'failed'::text, 'deleting'::text, 'deleted'::text]))),
    CONSTRAINT chunks_stored_size_check CHECK (((standalone_size >= 1) AND (standalone_size <= 4194320)))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.extents (
    stream_id uuid NOT NULL,
    offset_bytes bigint NOT NULL,
    length integer NOT NULL,
    chunk_id uuid,
    fragment_id uuid,
    source_offset integer DEFAULT 0 NOT NULL,
    CONSTRAINT extents_check CHECK (((chunk_id IS NULL) <> (fragment_id IS NULL))),
    CONSTRAINT extents_check1 CHECK (((source_offset + length) <= 4194304)),
    CONSTRAINT extents_length_check CHECK (((length >= 1) AND (length <= 4194304))),
    CONSTRAINT extents_offset_bytes_check CHECK ((offset_bytes >= 0)),
    CONSTRAINT extents_source_offset_check CHECK (((source_offset >= 0) AND (source_offset < 4194304)))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.external_buckets (
    id uuid NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    connection jsonb NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    access_encrypted bytea NOT NULL,
    secret_encrypted bytea NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT external_buckets_connection_check CHECK ((jsonb_typeof(connection) = 'object'::text)),
    CONSTRAINT external_buckets_name_check CHECK (((octet_length(name) >= 1) AND (octet_length(name) <= 128))),
    CONSTRAINT external_buckets_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.external_tests (
    id uuid NOT NULL,
    external_id uuid,
    revision bigint NOT NULL,
    connection_encrypted bytea,
    node_id uuid,
    attempts integer DEFAULT 0 NOT NULL,
    report jsonb DEFAULT '{}'::jsonb NOT NULL,
    cleanup_required boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT external_tests_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT external_tests_report_check CHECK ((jsonb_typeof(report) = 'object'::text)),
    CONSTRAINT external_tests_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.fragments (
    id uuid DEFAULT uuidv7() NOT NULL,
    owner_stream uuid,
    sealed boolean DEFAULT false NOT NULL,
    size integer NOT NULL,
    hash bytea NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    staging_storage_id uuid,
    staging_object_key text,
    file_id uuid,
    file_offset bigint,
    CONSTRAINT fragments_check CHECK ((((file_id IS NULL) = (file_offset IS NULL)) AND ((file_offset IS NULL) OR (file_offset >= 0)))),
    CONSTRAINT fragments_hash_check CHECK ((octet_length(hash) = 32)),
    CONSTRAINT fragments_size_check CHECK (((size >= 1) AND (size <= 4194304)))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.image_styles (
    bucket_id uuid NOT NULL,
    name character varying(128) NOT NULL COLLATE pg_catalog."C",
    enabled boolean NOT NULL,
    body text NOT NULL
);

CREATE TABLE public.integrity_issues (
    id uuid DEFAULT uuidv7() NOT NULL,
    task_id uuid NOT NULL,
    subject text NOT NULL,
    code text NOT NULL,
    chunk_id uuid,
    location_id uuid,
    stream_id uuid,
    bucket_id uuid,
    object_key text,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.integrity_packs (
    task_id uuid NOT NULL,
    pack_id uuid NOT NULL,
    error_code text
);

CREATE TABLE public.journal_buckets (
    bucket_id uuid NOT NULL,
    storage_id uuid NOT NULL,
    bucket_name text NOT NULL,
    generation bigint DEFAULT 1 NOT NULL,
    last_seq bigint DEFAULT 0 NOT NULL,
    published_seq bigint DEFAULT 0 NOT NULL,
    scanning boolean DEFAULT true NOT NULL,
    scan_after text,
    scan_until text,
    dirty boolean DEFAULT false NOT NULL,
    prepared_generation bigint DEFAULT 0 NOT NULL,
    prepare_error text,
    flush_seq bigint DEFAULT 0 NOT NULL,
    confirmed_log_bytes bigint DEFAULT 0 NOT NULL,
    CONSTRAINT journal_buckets_check CHECK (((published_seq >= 0) AND (published_seq <= last_seq))),
    CONSTRAINT journal_buckets_flush_seq_check CHECK ((flush_seq >= 0)),
    CONSTRAINT journal_buckets_generation_check CHECK ((generation > 0)),
    CONSTRAINT journal_buckets_last_seq_check CHECK ((last_seq >= 0)),
    CONSTRAINT journal_buckets_prepared_generation_check CHECK ((prepared_generation >= 0))
);

CREATE TABLE public.journal_dictionary (
    storage_id uuid NOT NULL,
    epoch uuid NOT NULL,
    identity_hash bytea NOT NULL,
    content_hash bytea NOT NULL,
    first_file uuid NOT NULL
);

CREATE TABLE public.journal_drafts (
    bucket_id uuid NOT NULL,
    seq bigint NOT NULL,
    page integer NOT NULL,
    end_offset bigint NOT NULL,
    range_count bigint NOT NULL,
    range_digest bytea NOT NULL,
    source_revision bigint,
    final_page boolean NOT NULL,
    ready_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    assigned boolean DEFAULT false NOT NULL,
    encrypted bytea NOT NULL
);

CREATE TABLE public.journal_entries (
    encrypt_frames boolean DEFAULT false NOT NULL,
    bucket_id uuid NOT NULL,
    seq bigint NOT NULL,
    generation bigint NOT NULL,
    operation text NOT NULL,
    object_key text,
    stream_id uuid,
    payload_revision bigint,
    attributes jsonb,
    recorded_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    history_subject boolean DEFAULT false NOT NULL,
    CONSTRAINT journal_entries_generation_check CHECK ((generation > 0)),
    CONSTRAINT journal_entries_operation_check CHECK ((operation = ANY (ARRAY['start'::text, 'ready'::text, 'put'::text, 'delete'::text, 'pause'::text, 'resume'::text, 'drop'::text]))),
    CONSTRAINT journal_entries_seq_check CHECK ((seq > 0))
);

CREATE TABLE public.journal_file_entries (
    file_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    seq bigint NOT NULL,
    byte_offset bigint NOT NULL,
    encoded_bytes bigint NOT NULL,
    page integer NOT NULL,
    final_page boolean NOT NULL,
    part_number integer,
    CONSTRAINT journal_file_entries_byte_offset_check CHECK ((byte_offset >= 0)),
    CONSTRAINT journal_file_entries_encoded_bytes_check CHECK ((encoded_bytes > 0))
);

CREATE TABLE public.journal_file_frames (
    file_id uuid NOT NULL,
    byte_offset bigint NOT NULL,
    encoded bytea NOT NULL
);

CREATE TABLE public.journal_files (
    encrypt_frames boolean DEFAULT false NOT NULL,
    id uuid NOT NULL,
    storage_id uuid NOT NULL,
    epoch uuid NOT NULL,
    first_seq bigint NOT NULL,
    last_seq bigint NOT NULL,
    previous_digest bytea NOT NULL,
    digest bytea NOT NULL,
    byte_count bigint DEFAULT 0 NOT NULL,
    oldest_at timestamp with time zone NOT NULL,
    part_cut bigint DEFAULT 0 NOT NULL,
    part_since_us bigint,
    upload_opened_at timestamp with time zone,
    mode text NOT NULL,
    state text NOT NULL,
    opened_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    upload_id text,
    etag text,
    object_version text,
    confirmed_at timestamp with time zone,
    CONSTRAINT journal_files_byte_count_check CHECK ((byte_count >= 0)),
    CONSTRAINT journal_files_first_seq_check CHECK ((first_seq > 0)),
    CONSTRAINT journal_files_mode_check CHECK ((mode = ANY (ARRAY['put'::text, 'multipart'::text]))),
    CONSTRAINT journal_files_part_cut_check CHECK ((part_cut >= 0)),
    CONSTRAINT journal_files_state_check CHECK ((state = ANY (ARRAY['open'::text, 'sealed'::text, 'published'::text, 'gc'::text, 'gone'::text])))
);

CREATE TABLE public.journal_holds (
    bucket_id uuid NOT NULL,
    seq bigint NOT NULL,
    storage_id uuid NOT NULL,
    unit text NOT NULL,
    address uuid NOT NULL,
    block_key uuid,
    CONSTRAINT journal_holds_unit_check CHECK ((unit = ANY (ARRAY['chunk'::text, 'pack'::text, 'raw'::text, 'fragment'::text])))
);

CREATE TABLE public.journal_parts (
    file_id uuid NOT NULL,
    number integer NOT NULL,
    byte_offset bigint NOT NULL,
    byte_count bigint NOT NULL,
    digest bytea NOT NULL,
    etag text,
    CONSTRAINT journal_parts_byte_count_check CHECK ((byte_count > 0)),
    CONSTRAINT journal_parts_byte_offset_check CHECK ((byte_offset >= 0)),
    CONSTRAINT journal_parts_number_check CHECK (((number >= 1) AND (number <= 10000)))
);

CREATE TABLE public.journal_recoveries (
    id uuid NOT NULL,
    state text NOT NULL,
    source bytea NOT NULL,
    selection jsonb,
    progress jsonb NOT NULL,
    error_detail text,
    revision bigint DEFAULT 1 NOT NULL,
    source_storage uuid NOT NULL,
    target_storage uuid,
    lease_token uuid,
    lease_until timestamp with time zone,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT journal_recoveries_revision_check CHECK ((revision > 0)),
    CONSTRAINT journal_recoveries_state_check CHECK ((state = ANY (ARRAY['locked'::text, 'preview'::text, 'queued'::text, 'verifying'::text, 'importing'::text, 'claiming'::text, 'completed'::text, 'failed'::text, 'cancelled'::text])))
);

CREATE TABLE public.journal_restore_materials (
    job uuid NOT NULL,
    identity_hash bytea NOT NULL,
    unit text NOT NULL,
    address uuid NOT NULL,
    native_id uuid NOT NULL,
    content_hash bytea NOT NULL
);

CREATE TABLE public.journal_snapshot_holds (
    bucket_id uuid NOT NULL,
    seq bigint NOT NULL,
    storage_id uuid NOT NULL,
    unit text NOT NULL,
    address uuid NOT NULL,
    block_key uuid
);

CREATE VIEW public.journal_protected_addresses AS
 SELECT journal_holds.address,
    journal_holds.unit
   FROM public.journal_holds
UNION ALL
 SELECT journal_snapshot_holds.address,
    journal_snapshot_holds.unit
   FROM public.journal_snapshot_holds
UNION ALL
 SELECT m.address,
    m.unit
   FROM (public.journal_restore_materials m
     JOIN public.journal_recoveries j ON ((j.id = m.job)))
  WHERE (j.state <> ALL (ARRAY['completed'::text, 'cancelled'::text]));

CREATE TABLE public.journal_restore_buckets (
    job uuid NOT NULL,
    source_bucket uuid NOT NULL,
    target_bucket uuid NOT NULL,
    target_name text NOT NULL,
    generation bigint NOT NULL,
    watermark bigint NOT NULL,
    state text NOT NULL,
    next_key text,
    restored_objects bigint DEFAULT 0 NOT NULL,
    restored_bytes bigint DEFAULT 0 NOT NULL,
    CONSTRAINT journal_restore_buckets_state_check CHECK ((state = ANY (ARRAY['planned'::text, 'building'::text, 'published'::text])))
);

CREATE TABLE public.journal_restore_items (
    job uuid NOT NULL,
    source_bucket uuid NOT NULL,
    object_key text NOT NULL,
    size bigint NOT NULL,
    etag text NOT NULL,
    metadata jsonb NOT NULL,
    checksums jsonb NOT NULL,
    payload text NOT NULL,
    modified_us bigint NOT NULL,
    content_type text NOT NULL,
    category text NOT NULL,
    stage_key text,
    logical_key text COLLATE pg_catalog."C",
    history_id character varying(32),
    history_seq bigint,
    history_time bigint,
    history_marker boolean DEFAULT false NOT NULL,
    origin_stream uuid
);

CREATE TABLE public.journal_restore_orphans (
    job uuid NOT NULL,
    address uuid NOT NULL,
    file_path text NOT NULL,
    byte_count bigint NOT NULL,
    CONSTRAINT journal_restore_orphans_byte_count_check CHECK ((byte_count >= 0))
);

CREATE TABLE public.journal_restore_ranges (
    job uuid NOT NULL,
    source_bucket uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    offset_bytes bigint NOT NULL,
    length bigint NOT NULL,
    source_offset bigint NOT NULL,
    kind text NOT NULL,
    native_id uuid NOT NULL,
    CONSTRAINT journal_restore_ranges_kind_check CHECK ((kind = ANY (ARRAY['raw'::text, 'chunk'::text, 'fragment'::text])))
);

CREATE TABLE public.journal_restore_scopes (
    storage_id uuid NOT NULL,
    job uuid NOT NULL,
    protect_unknown boolean DEFAULT true NOT NULL
);

CREATE TABLE public.journal_snapshot_buckets (
    snapshot_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    bucket_name text NOT NULL,
    generation bigint NOT NULL,
    watermark bigint NOT NULL,
    included boolean NOT NULL,
    mode_revision bigint NOT NULL
);

CREATE TABLE public.journal_snapshot_current (
    storage_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    seq bigint NOT NULL,
    deleted boolean NOT NULL
);

CREATE TABLE public.journal_snapshot_gc (
    storage_id uuid NOT NULL,
    object_id uuid NOT NULL,
    page_no bigint NOT NULL,
    kind text NOT NULL,
    file_path text NOT NULL,
    etag text NOT NULL,
    remote_version text,
    byte_count bigint NOT NULL,
    reclaim_at timestamp with time zone NOT NULL,
    CONSTRAINT journal_snapshot_gc_kind_check CHECK ((kind = ANY (ARRAY['segment'::text, 'page'::text, 'manifest'::text, 'checkpoint'::text])))
);

CREATE TABLE public.journal_snapshot_inputs (
    bucket_id uuid NOT NULL,
    seq bigint NOT NULL,
    page integer NOT NULL,
    encrypted bytea NOT NULL
);

CREATE TABLE public.journal_snapshot_members (
    owner uuid NOT NULL,
    family bigint NOT NULL,
    bucket_id uuid NOT NULL,
    generation bigint NOT NULL,
    seq bigint NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    deleted boolean NOT NULL,
    encoded_bytes bigint NOT NULL
);

CREATE TABLE public.journal_snapshot_pages (
    owner uuid NOT NULL,
    page_no bigint NOT NULL,
    family bigint NOT NULL,
    bucket_id uuid NOT NULL,
    description jsonb NOT NULL,
    encrypted bytea,
    byte_count bigint NOT NULL,
    etag text,
    remote_version text,
    gc_state text DEFAULT 'live'::text NOT NULL,
    CONSTRAINT journal_snapshot_pages_gc_state_check CHECK ((gc_state = ANY (ARRAY['live'::text, 'pending'::text, 'gone'::text])))
);

CREATE TABLE public.journal_snapshot_refs (
    snapshot_id uuid NOT NULL,
    position_no bigint NOT NULL,
    owner uuid NOT NULL,
    page_no bigint NOT NULL
);

CREATE TABLE public.journal_snapshot_usage (
    storage_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    page_bytes bigint NOT NULL,
    invalid_bytes bigint NOT NULL
);

CREATE TABLE public.journal_snapshot_work (
    snapshot_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    seq bigint NOT NULL,
    deleted boolean NOT NULL,
    output_row boolean DEFAULT true NOT NULL
);

CREATE TABLE public.journal_snapshots (
    encrypt_frames boolean DEFAULT false NOT NULL,
    id uuid NOT NULL,
    storage_id uuid NOT NULL,
    kind text NOT NULL,
    state text NOT NULL,
    parent uuid,
    revision bigint DEFAULT 0 NOT NULL,
    sequence_no bigint DEFAULT 0 NOT NULL,
    digest bytea,
    epoch uuid,
    page_limit bigint DEFAULT 0 NOT NULL,
    covered_bytes bigint DEFAULT 0 NOT NULL,
    manifest bytea,
    root_index bytea,
    manifest_etag text,
    manifest_version text,
    index_etag text,
    checkpoint_etag text,
    checkpoint_version text,
    manifest_size bigint DEFAULT 0 NOT NULL,
    index_size bigint DEFAULT 0 NOT NULL,
    planned_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    confirmed_at timestamp with time zone,
    gc_after timestamp with time zone,
    lease_token uuid,
    lease_until timestamp with time zone,
    attempts bigint DEFAULT 0 NOT NULL,
    retry_after timestamp with time zone,
    error_detail text,
    checkpoint_body bytea,
    checkpoint_size bigint DEFAULT 0 NOT NULL,
    CONSTRAINT journal_snapshots_kind_check CHECK ((kind = ANY (ARRAY['append'::text, 'compact'::text, 'new'::text]))),
    CONSTRAINT journal_snapshots_state_check CHECK ((state = ANY (ARRAY['queued'::text, 'building'::text, 'prepared'::text, 'current'::text, 'retained'::text, 'failed'::text, 'gone'::text])))
);

CREATE TABLE public.journal_stores (
    storage_id uuid NOT NULL,
    policy jsonb NOT NULL,
    pending_policy jsonb,
    revision bigint DEFAULT 1 NOT NULL,
    descriptor jsonb,
    marker_installed boolean DEFAULT false NOT NULL,
    emitted_seq bigint DEFAULT 0 NOT NULL,
    seal_digest bytea,
    allocated_seq bigint DEFAULT 0 NOT NULL,
    allocated_digest bytea,
    open_file uuid,
    last_bucket uuid,
    lease_token uuid,
    lease_until timestamp with time zone,
    flush_requested boolean DEFAULT false NOT NULL,
    confirmed_at timestamp with time zone,
    last_error text,
    snapshot_id uuid,
    snapshot_revision bigint DEFAULT 0 NOT NULL,
    snapshot_log_bytes bigint DEFAULT 0 NOT NULL,
    snapshot_auto_due boolean DEFAULT false NOT NULL,
    snapshot_delete_bytes bigint DEFAULT 0 NOT NULL,
    snapshot_invalid_bytes bigint DEFAULT 0 NOT NULL,
    snapshot_token uuid,
    snapshot_lease_until timestamp with time zone,
    snapshot_gc_error text,
    CONSTRAINT journal_stores_allocated_seq_check CHECK ((allocated_seq >= 0)),
    CONSTRAINT journal_stores_emitted_seq_check CHECK ((emitted_seq >= 0)),
    CONSTRAINT journal_stores_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.key_fingerprints (
    key_id text NOT NULL,
    algorithm text NOT NULL,
    fingerprint bytea NOT NULL,
    CONSTRAINT key_fingerprints_fingerprint_check CHECK ((octet_length(fingerprint) = 32))
);

CREATE TABLE public.key_replacements (
    id uuid NOT NULL,
    actor text NOT NULL,
    plan jsonb NOT NULL,
    result jsonb,
    expires_at timestamp with time zone NOT NULL
);

CREATE TABLE public.maintenance_controls (
    policy text CONSTRAINT maintenance_controls_kind_not_null NOT NULL,
    paused boolean DEFAULT false NOT NULL,
    last_scheduled_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT maintenance_controls_policy_check CHECK ((policy = ANY (ARRAY['pack'::text, 'reuse'::text, 'reclaim'::text, 'repack'::text, 'range'::text, 'gc'::text, 'cleanup'::text])))
);

CREATE TABLE public.maintenance_previews (
    id uuid DEFAULT uuidv7() NOT NULL,
    actor_id uuid NOT NULL,
    token_id uuid,
    action text NOT NULL,
    parameters jsonb NOT NULL,
    fingerprint text NOT NULL,
    expires_at timestamp with time zone DEFAULT (now() + '00:10:00'::interval) NOT NULL,
    task_id uuid,
    CONSTRAINT maintenance_previews_action_check CHECK ((action = ANY (ARRAY['unpack'::text, 'sweep'::text, 'quarantine'::text, 'recheck'::text])))
);

CREATE TABLE public.managed_keys (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL,
    purpose text NOT NULL,
    key_algorithm text DEFAULT 'raw'::text CONSTRAINT managed_keys_algorithm_not_null NOT NULL,
    secret_encrypted bytea,
    fingerprint bytea NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone,
    recovery_read_only boolean DEFAULT false NOT NULL,
    CONSTRAINT managed_keys_algorithm_check CHECK ((key_algorithm = ANY (ARRAY['raw'::text, 'aes-256-gcm'::text, 'chacha20-poly1305'::text]))),
    CONSTRAINT managed_keys_fingerprint_check CHECK ((octet_length(fingerprint) = 32)),
    CONSTRAINT managed_keys_name_check CHECK (((octet_length(name) >= 1) AND (octet_length(name) <= 128))),
    CONSTRAINT managed_keys_purpose_check CHECK ((purpose = ANY (ARRAY['access'::text, 'signing'::text, 'block'::text])))
);

CREATE TABLE public.media_operations (
    id uuid DEFAULT uuidv7() NOT NULL,
    user_id uuid NOT NULL,
    token_id uuid,
    client_id uuid NOT NULL,
    request_hash bytea NOT NULL,
    result jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT media_operations_request_hash_check CHECK ((octet_length(request_hash) = 32))
);

CREATE TABLE public.member_bucket_grants (
    user_id uuid CONSTRAINT member_grants_user_id_not_null NOT NULL,
    project_id uuid CONSTRAINT member_grants_project_id_not_null NOT NULL,
    bucket_id uuid CONSTRAINT member_grants_bucket_id_not_null NOT NULL,
    actions text[] CONSTRAINT member_grants_actions_not_null NOT NULL,
    CONSTRAINT member_grants_actions_check CHECK ((actions <@ ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text, 'bucket.settings'::text, 'storage.inspect'::text, 'object.versions.list'::text, 'object.versions.read'::text, 'object.versions.delete'::text, 'object.versions.restore'::text]))
);

CREATE TABLE public.member_external_grants (
    user_id uuid NOT NULL,
    project_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    actions text[] NOT NULL,
    CONSTRAINT member_external_grants_actions_check CHECK ((actions <@ ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text]))
);

CREATE TABLE public.mirroring_keys (
    bucket_id uuid NOT NULL,
    object_key text NOT NULL,
    blocked boolean DEFAULT false NOT NULL,
    task_id uuid,
    revision bigint DEFAULT 0 NOT NULL,
    external_id uuid,
    external_revision bigint,
    missing_until bigint DEFAULT 0 NOT NULL,
    retry_after bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.mokyu_meta (
    singleton boolean DEFAULT true NOT NULL,
    schema_version bigint NOT NULL,
    deployment_id uuid NOT NULL,
    gc_paused boolean DEFAULT false NOT NULL,
    maintenance boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    access_coverage_since timestamp with time zone DEFAULT now() NOT NULL,
    access_flushed_at timestamp with time zone DEFAULT now() NOT NULL,
    project_management boolean DEFAULT false NOT NULL,
    pack_creation_paused boolean DEFAULT false NOT NULL,
    deployment_mode text DEFAULT 'single'::text NOT NULL,
    deployment_key_fingerprint bytea,
    deployment_mode_revision bigint DEFAULT 1 NOT NULL,
    control_epoch bigint DEFAULT 0 NOT NULL,
    remote_work boolean DEFAULT false NOT NULL,
    node_directory_revision bigint DEFAULT 1 NOT NULL,
    CONSTRAINT mokyu_meta_control_epoch_check CHECK ((control_epoch >= 0)),
    CONSTRAINT mokyu_meta_deployment_key_fingerprint_check CHECK (((deployment_key_fingerprint IS NULL) OR (octet_length(deployment_key_fingerprint) = 32))),
    CONSTRAINT mokyu_meta_deployment_mode_check CHECK ((deployment_mode = ANY (ARRAY['single'::text, 'single_control'::text, 'cluster'::text]))),
    CONSTRAINT mokyu_meta_deployment_mode_revision_check CHECK ((deployment_mode_revision > 0)),
    CONSTRAINT mokyu_meta_singleton_check CHECK (singleton)
);

CREATE TABLE public.multipart_carriers (
    location_id uuid NOT NULL,
    upload_id uuid,
    stream_id uuid,
    storage_id uuid NOT NULL,
    created_at bigint NOT NULL
);

CREATE TABLE public.multipart_files (
    id uuid DEFAULT uuidv7() NOT NULL,
    upload_id uuid,
    storage_id uuid NOT NULL,
    source_id uuid,
    reclaim_pending boolean DEFAULT false NOT NULL,
    state text DEFAULT 'open'::text NOT NULL,
    node_id uuid,
    CONSTRAINT multipart_files_state_check CHECK ((state = ANY (ARRAY['open'::text, 'sealed'::text, 'deleting'::text])))
);

CREATE TABLE public.multipart_tails (
    fragment_id uuid NOT NULL,
    upload_id uuid NOT NULL,
    node_id uuid NOT NULL,
    created_at bigint NOT NULL,
    object_key text NOT NULL,
    requested boolean DEFAULT false NOT NULL,
    token uuid,
    retry_at bigint DEFAULT 0 NOT NULL,
    source_error text
);

CREATE TABLE public.node_access (
    node_id uuid NOT NULL,
    boot_id uuid NOT NULL,
    sequence bigint NOT NULL,
    request_hash bytea NOT NULL,
    received_at timestamp with time zone NOT NULL,
    gap_since timestamp with time zone NOT NULL,
    CONSTRAINT node_access_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT node_access_sequence_check CHECK ((sequence > 0))
);

CREATE TABLE public.node_boots (
    node_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    boot_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    retired_at timestamp with time zone,
    CONSTRAINT node_boots_credential_generation_check CHECK ((credential_generation > 0))
);

CREATE TABLE public.node_completion_parts (
    upload_id uuid NOT NULL,
    ordinal integer NOT NULL,
    part_number integer NOT NULL,
    stream_id uuid NOT NULL,
    size bigint NOT NULL,
    etag text NOT NULL,
    checksums jsonb NOT NULL,
    CONSTRAINT node_completion_parts_ordinal_check CHECK (((ordinal >= 0) AND (ordinal <= 9999))),
    CONSTRAINT node_completion_parts_part_number_check CHECK (((part_number >= 1) AND (part_number <= 10000))),
    CONSTRAINT node_completion_parts_size_check CHECK ((size >= 0))
);

CREATE TABLE public.node_completions (
    upload_id uuid NOT NULL,
    manifest_hash text NOT NULL,
    conditions jsonb NOT NULL,
    summary jsonb NOT NULL
);

CREATE TABLE public.node_handoffs (
    node_id uuid NOT NULL,
    operation uuid NOT NULL,
    revision bigint NOT NULL,
    state text NOT NULL,
    CONSTRAINT node_handoffs_revision_check CHECK ((revision > 0)),
    CONSTRAINT node_handoffs_state_check CHECK ((state = ANY (ARRAY['serving'::text, 'preparing'::text, 'offline_ready'::text, 'resuming'::text])))
);

CREATE TABLE public.node_key_rotations (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    expected_generation bigint NOT NULL,
    phase text NOT NULL,
    previous_key character varying(43) NOT NULL,
    public_key character varying(43),
    retire_after bigint,
    CONSTRAINT node_key_rotations_phase_check CHECK ((phase = ANY (ARRAY['requested'::text, 'prepared'::text, 'fencing'::text, 'committed'::text])))
);

CREATE TABLE public.node_multipart_operations (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    request_hash bytea NOT NULL,
    outcome jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT node_multipart_operations_request_hash_check CHECK ((octet_length(request_hash) = 32))
);

CREATE TABLE public.node_native_work (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    boot_id uuid NOT NULL,
    fence uuid NOT NULL,
    target_stream uuid,
    token uuid NOT NULL,
    storage_id uuid NOT NULL,
    read_lease uuid,
    work jsonb NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    result_hash bytea,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT node_native_work_result_hash_check CHECK (((result_hash IS NULL) OR (octet_length(result_hash) = 32)))
);

CREATE TABLE public.node_notices (
    node_id uuid NOT NULL,
    slot smallint NOT NULL,
    generation uuid NOT NULL,
    event_id uuid NOT NULL,
    scope text NOT NULL,
    resource_id uuid NOT NULL,
    object_key text NOT NULL,
    retry_at timestamp with time zone,
    CONSTRAINT node_notices_scope_check CHECK ((scope = ANY (ARRAY['object'::text, 'bucket'::text, 'storage'::text, 'reset'::text]))),
    CONSTRAINT node_notices_slot_check CHECK (((slot >= 0) AND (slot <= 1023)))
);

CREATE TABLE public.node_object_changes (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    request_hash bytea NOT NULL,
    outcome jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT node_object_changes_outcome_check CHECK (((outcome = ANY (ARRAY['"applied"'::jsonb, '"no_such_key"'::jsonb, '"precondition_failed"'::jsonb])) OR ((outcome ? 'removed'::text) AND ((outcome - 'removed'::text) = '{}'::jsonb) AND (jsonb_typeof((outcome -> 'removed'::text)) = 'array'::text)) OR ((outcome ? 'deleted_batch'::text) AND ((outcome - 'deleted_batch'::text) = '{}'::jsonb) AND (jsonb_typeof((outcome -> 'deleted_batch'::text)) = 'array'::text)))),
    CONSTRAINT node_object_changes_request_hash_check CHECK ((octet_length(request_hash) = 32))
);

CREATE TABLE public.node_read_permits (
    token uuid NOT NULL,
    read_id uuid NOT NULL
);

CREATE TABLE public.node_read_sources (
    window_id uuid NOT NULL,
    kind text NOT NULL,
    location_id uuid NOT NULL,
    CONSTRAINT node_read_sources_kind_check CHECK ((kind = ANY (ARRAY['chunk'::text, 'pack'::text, 'raw'::text, 'fragment'::text])))
);

CREATE TABLE public.node_read_windows (
    id uuid DEFAULT uuidv7() NOT NULL,
    read_id uuid NOT NULL,
    offset_bytes bigint NOT NULL,
    end_bytes bigint NOT NULL,
    mapping jsonb NOT NULL,
    CONSTRAINT node_read_windows_check CHECK ((end_bytes > offset_bytes)),
    CONSTRAINT node_read_windows_mapping_check CHECK ((octet_length((mapping)::text) <= 4194304)),
    CONSTRAINT node_read_windows_offset_bytes_check CHECK ((offset_bytes >= 0))
);

CREATE TABLE public.node_reads (
    read_id uuid NOT NULL,
    node_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    boot_id uuid NOT NULL,
    fence uuid NOT NULL,
    operation_id uuid NOT NULL,
    request_hash bytea NOT NULL,
    payload_revision bigint NOT NULL,
    offset_bytes bigint NOT NULL,
    end_bytes bigint NOT NULL,
    replica_allowed boolean DEFAULT false NOT NULL,
    CONSTRAINT node_reads_check CHECK ((end_bytes >= offset_bytes)),
    CONSTRAINT node_reads_credential_generation_check CHECK ((credential_generation > 0)),
    CONSTRAINT node_reads_offset_bytes_check CHECK ((offset_bytes >= 0)),
    CONSTRAINT node_reads_payload_revision_check CHECK ((payload_revision > 0)),
    CONSTRAINT node_reads_request_hash_check CHECK ((octet_length(request_hash) = 32))
);

CREATE TABLE public.node_reports (
    node_id uuid NOT NULL,
    boot_id uuid NOT NULL,
    sequence bigint DEFAULT 0 NOT NULL,
    started_at timestamp with time zone NOT NULL,
    sampled_at timestamp with time zone,
    received_at timestamp with time zone DEFAULT now() NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    status jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT node_reports_metadata_check CHECK ((octet_length((metadata)::text) <= 65536)),
    CONSTRAINT node_reports_sequence_check CHECK ((sequence >= 0)),
    CONSTRAINT node_reports_status_check CHECK ((octet_length((status)::text) <= 32768))
);

CREATE TABLE public.node_runtime_samples (
    node_id uuid NOT NULL,
    boot_id uuid NOT NULL,
    sequence bigint NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL,
    uptime_seconds bigint NOT NULL,
    data jsonb NOT NULL,
    CONSTRAINT node_runtime_samples_data_check CHECK ((octet_length((data)::text) <= 16384)),
    CONSTRAINT node_runtime_samples_sequence_check CHECK ((sequence > 0)),
    CONSTRAINT node_runtime_samples_uptime_seconds_check CHECK ((uptime_seconds >= 0))
);

CREATE TABLE public.node_sessions (
    node_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    boot_id uuid NOT NULL,
    fence uuid NOT NULL,
    epoch bigint NOT NULL,
    connection_id uuid NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    sequence bigint DEFAULT 0 NOT NULL,
    draining boolean DEFAULT false NOT NULL,
    CONSTRAINT node_sessions_credential_generation_check CHECK ((credential_generation > 0)),
    CONSTRAINT node_sessions_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT node_sessions_sequence_check CHECK ((sequence >= 0))
);

CREATE TABLE public.node_work (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    boot_id uuid NOT NULL,
    fence uuid NOT NULL,
    request_hash bytea NOT NULL,
    task_id uuid,
    token uuid NOT NULL,
    maintenance_token uuid NOT NULL,
    plan jsonb,
    storage_encrypted bytea,
    expires_at timestamp with time zone NOT NULL,
    result_hash bytea,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT node_work_check CHECK (((plan IS NULL) = (storage_encrypted IS NULL))),
    CONSTRAINT node_work_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT node_work_result_hash_check CHECK (((result_hash IS NULL) OR (octet_length(result_hash) = 32)))
);

CREATE TABLE public.node_write_batches (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    batch_id bigint NOT NULL,
    request_hash bytea NOT NULL,
    end_bytes bigint NOT NULL,
    plan jsonb NOT NULL,
    ready boolean DEFAULT false NOT NULL,
    commit_hash bytea,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    packing jsonb,
    CONSTRAINT node_write_batches_batch_id_check CHECK ((batch_id > 0)),
    CONSTRAINT node_write_batches_check CHECK (((commit_hash IS NULL) OR ready)),
    CONSTRAINT node_write_batches_commit_hash_check CHECK ((octet_length(commit_hash) = 32)),
    CONSTRAINT node_write_batches_end_bytes_check CHECK ((end_bytes > 0)),
    CONSTRAINT node_write_batches_packing_check CHECK (((packing IS NULL) OR ((jsonb_typeof(packing) = 'object'::text) AND (octet_length((packing)::text) <= 262144)))),
    CONSTRAINT node_write_batches_plan_check CHECK (((jsonb_typeof(plan) = 'array'::text) AND (octet_length((plan)::text) <= 262144))),
    CONSTRAINT node_write_batches_request_hash_check CHECK ((octet_length(request_hash) = 32))
);

CREATE TABLE public.node_write_local (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    request_hash bytea NOT NULL,
    size bigint NOT NULL,
    CONSTRAINT node_write_local_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT node_write_local_size_check CHECK (((size >= 0) AND (size <= '5368709120'::bigint)))
);

CREATE TABLE public.node_write_permits (
    token uuid NOT NULL,
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    batch_id bigint
);

CREATE TABLE public.node_write_raw (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    request_hash bytea NOT NULL,
    source_id uuid NOT NULL,
    size bigint NOT NULL,
    digest bytea NOT NULL,
    content_hash bytea,
    committed boolean NOT NULL,
    CONSTRAINT node_write_raw_content_hash_check CHECK ((octet_length(content_hash) = 32)),
    CONSTRAINT node_write_raw_digest_check CHECK ((octet_length(digest) = 16)),
    CONSTRAINT node_write_raw_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT node_write_raw_size_check CHECK ((size >= 0))
);

CREATE TABLE public.node_write_tails (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    request_hash bytea NOT NULL,
    fragment_id uuid NOT NULL,
    storage_id uuid NOT NULL,
    object_key text NOT NULL,
    offset_bytes bigint NOT NULL,
    size integer NOT NULL,
    committed boolean DEFAULT false NOT NULL,
    CONSTRAINT node_write_tails_offset_bytes_check CHECK ((offset_bytes >= 0)),
    CONSTRAINT node_write_tails_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT node_write_tails_size_check CHECK ((size > 0))
);

CREATE TABLE public.node_writes (
    node_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    credential_generation bigint NOT NULL,
    boot_id uuid NOT NULL,
    fence uuid NOT NULL,
    request_hash bytea NOT NULL,
    stream_id uuid,
    lease_id uuid,
    storage_id uuid,
    block_key_id uuid,
    profile jsonb NOT NULL,
    state text DEFAULT 'active'::text NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    completed_at timestamp with time zone,
    expected_size bigint,
    next_batch bigint DEFAULT 1 NOT NULL,
    next_offset bigint DEFAULT 0 NOT NULL,
    publish_hash bytea,
    result jsonb,
    copy_source jsonb,
    upload_id uuid,
    part_number integer,
    checksum_algorithm text,
    completion_upload uuid,
    CONSTRAINT node_writes_check CHECK (((state = 'active'::text) = (completed_at IS NULL))),
    CONSTRAINT node_writes_check2 CHECK (((state = 'published'::text) = (result IS NOT NULL))),
    CONSTRAINT node_writes_check3 CHECK (((upload_id IS NULL) = (part_number IS NULL))),
    CONSTRAINT node_writes_check4 CHECK (((upload_id IS NULL) OR (copy_source IS NULL))),
    CONSTRAINT node_writes_check5 CHECK (((completion_upload IS NULL) OR ((upload_id IS NULL) AND (copy_source IS NULL)))),
    CONSTRAINT node_writes_copy_source_check CHECK (((copy_source IS NULL) OR (jsonb_typeof(copy_source) = 'object'::text))),
    CONSTRAINT node_writes_credential_generation_check CHECK ((credential_generation > 0)),
    CONSTRAINT node_writes_expected_size_check CHECK ((expected_size >= 0)),
    CONSTRAINT node_writes_next_batch_check CHECK ((next_batch > 0)),
    CONSTRAINT node_writes_next_offset_check CHECK ((next_offset >= 0)),
    CONSTRAINT node_writes_part_number_check CHECK (((part_number >= 1) AND (part_number <= 10000))),
    CONSTRAINT node_writes_profile_check CHECK (((jsonb_typeof(profile) = 'object'::text) AND (octet_length((profile)::text) <= 32768))),
    CONSTRAINT node_writes_publish_hash_check CHECK ((octet_length(publish_hash) = 32)),
    CONSTRAINT node_writes_publish_receipt CHECK (((result IS NULL) OR (publish_hash IS NOT NULL))),
    CONSTRAINT node_writes_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT node_writes_result_check CHECK (((jsonb_typeof(result) = 'object'::text) AND (octet_length((result)::text) <= 4096))),
    CONSTRAINT node_writes_state_check CHECK ((state = ANY (ARRAY['active'::text, 'aborted'::text, 'published'::text])))
);

CREATE TABLE public.nodes (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL,
    role text CONSTRAINT nodes_kind_not_null NOT NULL,
    credential_encrypted bytea,
    enabled boolean DEFAULT true NOT NULL,
    last_seen_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    status text DEFAULT 'registered'::text NOT NULL,
    recovery_required boolean DEFAULT false NOT NULL,
    lease_expires_at timestamp with time zone,
    credential_generation bigint DEFAULT 1 NOT NULL,
    data_region text,
    data_url text,
    node_public_key character varying(43),
    key_generation bigint,
    node_endpoint text,
    endpoint_generation bigint,
    CONSTRAINT nodes_credential_generation_check CHECK ((credential_generation > 0)),
    CONSTRAINT nodes_name_check CHECK (((octet_length(name) >= 1) AND (octet_length(name) <= 128))),
    CONSTRAINT nodes_role_check CHECK ((role = ANY (ARRAY['control'::text, 'relay'::text, 'data'::text, 'worker'::text, 'node'::text, 'storage'::text])))
);

CREATE TABLE public.nonce_counters (
    block_key_id uuid NOT NULL,
    type_tag bigint NOT NULL,
    reserved_id bigint DEFAULT 0 NOT NULL,
    CONSTRAINT nonce_counters_reserved_id_check CHECK ((reserved_id >= 0)),
    CONSTRAINT nonce_counters_type_tag_check CHECK (((type_tag >= 0) AND (type_tag <= 31)))
);

CREATE TABLE public.nonce_observations (
    block_key_id uuid NOT NULL,
    data jsonb NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT nonce_observations_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.notification_consumers (
    node_id uuid NOT NULL,
    generation uuid NOT NULL,
    role text NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    CONSTRAINT notification_consumers_role_check CHECK ((role = ANY (ARRAY['control'::text, 'relay'::text, 'data'::text, 'worker'::text, 'node'::text, 'storage'::text])))
);

CREATE TABLE public.notification_targets (
    notification_id uuid NOT NULL,
    node_id uuid NOT NULL,
    generation uuid NOT NULL,
    claim_token uuid,
    claim_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    applied_at timestamp with time zone,
    retired_at timestamp with time zone,
    CONSTRAINT notification_targets_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT notification_targets_check CHECK (((claim_token IS NULL) = (claim_until IS NULL))),
    CONSTRAINT notification_targets_check1 CHECK (((applied_at IS NULL) OR (retired_at IS NULL)))
);

CREATE TABLE public.notifications (
    id uuid DEFAULT uuidv7() NOT NULL,
    transaction_id xid8 DEFAULT pg_current_xact_id() NOT NULL,
    scope text NOT NULL,
    resource_id uuid NOT NULL,
    object_key text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT notifications_check CHECK (((scope = 'object'::text) = (object_key <> ''::text))),
    CONSTRAINT notifications_object_key_check CHECK ((octet_length(object_key) <= 1024)),
    CONSTRAINT notifications_scope_check CHECK ((scope = ANY (ARRAY['object'::text, 'bucket'::text, 'storage'::text])))
);

CREATE TABLE public.object_time_points (
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    seq bigint NOT NULL,
    seen_us bigint NOT NULL,
    stream_id uuid
);

CREATE TABLE public.object_version_clocks (
    bucket_id uuid NOT NULL,
    version_seq bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.object_versions (
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    seq bigint NOT NULL,
    version_id text NOT NULL,
    stream_id uuid,
    modified_us bigint NOT NULL
);

CREATE TABLE public.object_write_receipts (
    stream_id uuid NOT NULL,
    version_id character varying(36) NOT NULL
);

CREATE TABLE public.objects (
    bucket_id uuid NOT NULL,
    object_key text CONSTRAINT objects_key_not_null NOT NULL COLLATE pg_catalog."C",
    stream_id uuid,
    write_token uuid CONSTRAINT objects_write_epoch_not_null NOT NULL,
    catalog_size bigint,
    catalog_modified timestamp with time zone,
    catalog_type text,
    catalog_category text,
    catalog_public boolean,
    version_switch boolean DEFAULT false NOT NULL,
    CONSTRAINT objects_key_check CHECK (((octet_length(object_key) >= 1) AND (octet_length(object_key) <= 1024)))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.pack_access_windows (
    pack_id uuid NOT NULL,
    window_start timestamp with time zone NOT NULL,
    downloads bigint DEFAULT 0 NOT NULL,
    downloaded_bytes bigint DEFAULT 0 NOT NULL,
    partial_downloads bigint DEFAULT 0 NOT NULL,
    useful_bytes bigint DEFAULT 0 NOT NULL,
    partial_bytes bigint DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.pack_changes (
    pack_id uuid NOT NULL,
    generation bigint DEFAULT 1 NOT NULL,
    next_check_at timestamp with time zone DEFAULT now() NOT NULL,
    reason text DEFAULT 'reuse'::text NOT NULL,
    CONSTRAINT pack_changes_reason_check CHECK ((reason = ANY (ARRAY['reuse'::text, 'reclaim'::text])))
);

CREATE TABLE public.pack_inputs (
    task_id uuid NOT NULL,
    chunk_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.pack_maintenance (
    stream_id uuid NOT NULL,
    cursor bigint DEFAULT 0 NOT NULL,
    generation bigint DEFAULT 1 NOT NULL,
    next_check_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    reason text DEFAULT 'pack'::text NOT NULL
);

CREATE TABLE public.pack_member_access_windows (
    window_start timestamp with time zone NOT NULL,
    pack_id uuid NOT NULL,
    chunk_id uuid NOT NULL,
    downloads bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.pack_members (
    pack_id uuid NOT NULL,
    ordinal integer NOT NULL,
    chunk_id uuid NOT NULL,
    offset_bytes bigint NOT NULL,
    encoding_uuid uuid,
    encoded_size integer,
    compressed boolean,
    encryption_algorithm text,
    block_key_id uuid,
    nonce bytea,
    CONSTRAINT pack_members_encoded_size_check CHECK (((encoded_size >= 1) AND (encoded_size <= 4194320))),
    CONSTRAINT pack_members_nonce_check CHECK (((nonce IS NULL) OR (octet_length(nonce) = 12))),
    CONSTRAINT pack_members_offset_bytes_check CHECK ((offset_bytes >= 0)),
    CONSTRAINT pack_members_ordinal_check CHECK ((ordinal >= 0))
);

CREATE TABLE public.pack_read_shapes (
    stream_id uuid NOT NULL,
    start_bytes bigint NOT NULL,
    end_bytes bigint NOT NULL,
    requests bigint NOT NULL,
    observed_hour bigint NOT NULL,
    saved_gets bigint NOT NULL,
    CONSTRAINT pack_read_shapes_check CHECK (((start_bytes >= 0) AND (end_bytes > start_bytes) AND (requests > 0) AND (saved_gets >= 0)))
);

CREATE TABLE public.pack_repack_queue (
    task_id uuid NOT NULL,
    stream_id uuid NOT NULL,
    saved_gets bigint NOT NULL
);

CREATE TABLE public.packs (
    id uuid DEFAULT uuidv7() NOT NULL,
    encryption_algorithm text CONSTRAINT packs_algorithm_not_null NOT NULL,
    raw_size bigint NOT NULL,
    stored_size bigint,
    pack_compressed boolean DEFAULT false CONSTRAINT packs_compressed_not_null NOT NULL,
    nonce bytea,
    digest bytea,
    member_count integer NOT NULL,
    state text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    unreferenced_at timestamp with time zone,
    deleted_at timestamp with time zone,
    owner_task uuid,
    range_checked_at timestamp with time zone,
    stored_at timestamp with time zone,
    storage_id uuid CONSTRAINT packs_storage_target_id_not_null NOT NULL,
    block_key_id uuid,
    pack_fingerprint bytea NOT NULL,
    quarantined_at timestamp with time zone,
    quarantine_code text,
    quarantine_revision bigint DEFAULT 0 NOT NULL,
    nonce_id bigint,
    gc_retry_at timestamp with time zone,
    CONSTRAINT packs_algorithm_check CHECK ((encryption_algorithm = ANY (ARRAY['none'::text, 'aes-256-gcm'::text, 'chacha20-poly1305'::text]))),
    CONSTRAINT packs_block_key_check CHECK ((((encryption_algorithm = 'none'::text) AND (block_key_id IS NULL)) OR ((encryption_algorithm <> 'none'::text) AND (block_key_id IS NOT NULL)))),
    CONSTRAINT packs_digest_check CHECK (((digest IS NULL) OR (octet_length(digest) = 32))),
    CONSTRAINT packs_fingerprint_size CHECK ((octet_length(pack_fingerprint) = 32)),
    CONSTRAINT packs_member_count_check CHECK ((member_count >= 2)),
    CONSTRAINT packs_nonce_check CHECK (((nonce IS NULL) OR (octet_length(nonce) = 12))),
    CONSTRAINT packs_nonce_id CHECK ((((encryption_algorithm = 'none'::text) AND (nonce_id IS NULL) AND (nonce IS NULL) AND (block_key_id IS NULL)) OR ((encryption_algorithm <> 'none'::text) AND (block_key_id IS NOT NULL) AND (((nonce IS NULL) AND (nonce_id IS NULL) AND (state <> 'ready'::text)) OR ((nonce IS NOT NULL) AND (nonce_id IS NOT NULL) AND (nonce_id > 0)))))),
    CONSTRAINT packs_quarantine CHECK (((quarantined_at IS NULL) = (quarantine_code IS NULL))),
    CONSTRAINT packs_quarantine_revision CHECK ((quarantine_revision >= 0)),
    CONSTRAINT packs_raw_size_check CHECK ((raw_size > 0)),
    CONSTRAINT packs_state_check CHECK ((state = ANY (ARRAY['preparing'::text, 'ready'::text, 'retired'::text, 'deleting'::text, 'deleted'::text])))
);

CREATE TABLE public.parts (
    upload_id uuid NOT NULL,
    part_number integer NOT NULL,
    stream_id uuid,
    write_token uuid CONSTRAINT parts_write_epoch_not_null NOT NULL,
    quota_size bigint DEFAULT 0 NOT NULL,
    remote_node_id uuid,
    remote_etag text,
    remote_token uuid,
    remote_expires_at timestamp with time zone,
    remote_retry_at timestamp with time zone DEFAULT now() NOT NULL,
    remote_error text,
    remote_cached boolean DEFAULT false NOT NULL,
    CONSTRAINT parts_part_number_check CHECK (((part_number >= 1) AND (part_number <= 10000))),
    CONSTRAINT parts_quota_size_check CHECK ((quota_size >= 0))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.pending_uploads (
    chunk_id uuid NOT NULL,
    stream_id uuid,
    offset_bytes bigint NOT NULL,
    staged_size bigint CONSTRAINT pending_uploads_cache_size_not_null NOT NULL,
    source_pack_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    next_retry_at timestamp with time zone NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    owner_task uuid,
    staging_storage_id uuid,
    staging_object_key text,
    node_id uuid,
    encoding_policy jsonb,
    CONSTRAINT pending_uploads_cache_size_check CHECK ((staged_size > 0)),
    CONSTRAINT pending_uploads_offset_bytes_check CHECK ((offset_bytes >= 0))
);

CREATE TABLE public.physical_demand (
    unit smallint NOT NULL,
    physical_id uuid NOT NULL,
    last_read bigint NOT NULL,
    read_count bigint NOT NULL,
    served_bytes bigint NOT NULL,
    origin_reads bigint NOT NULL,
    CONSTRAINT physical_demand_unit_check CHECK (((unit >= 0) AND (unit <= 3)))
);

CREATE TABLE public.physical_demand_windows (
    unit smallint NOT NULL,
    physical_id uuid NOT NULL,
    hour_start bigint NOT NULL,
    read_count bigint NOT NULL,
    served_bytes bigint NOT NULL,
    origin_reads bigint NOT NULL,
    CONSTRAINT physical_demand_windows_unit_check CHECK (((unit >= 0) AND (unit <= 3)))
);

CREATE TABLE public.project_members (
    user_id uuid NOT NULL,
    project_id uuid NOT NULL,
    role text NOT NULL,
    scope text NOT NULL,
    CONSTRAINT project_members_role_check CHECK ((role = ANY (ARRAY['reader'::text, 'writer'::text, 'maintainer'::text]))),
    CONSTRAINT project_members_scope_check CHECK ((scope = ANY (ARRAY['all'::text, 'selected'::text])))
);

CREATE TABLE public.projects (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    builtin boolean DEFAULT false NOT NULL,
    allow_bucket_create boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT projects_description_check CHECK ((octet_length(description) <= 2000)),
    CONSTRAINT projects_name_check CHECK (((octet_length(name) >= 1) AND (octet_length(name) <= 128)))
);

CREATE TABLE public.quota_reservations (
    id uuid DEFAULT uuidv7() NOT NULL,
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    stream_id uuid,
    upload_id uuid,
    result_stream_id uuid,
    closed boolean DEFAULT false NOT NULL,
    replaced_stream_id uuid,
    credit_bytes bigint DEFAULT 0 NOT NULL,
    logical_bytes bigint DEFAULT 0 NOT NULL,
    inflight_bytes bigint DEFAULT 0 NOT NULL,
    CONSTRAINT quota_reservations_check CHECK (((stream_id IS NULL) <> (upload_id IS NULL))),
    CONSTRAINT quota_reservations_credit_bytes_check CHECK ((credit_bytes >= 0)),
    CONSTRAINT quota_reservations_inflight_bytes_check CHECK ((inflight_bytes >= 0)),
    CONSTRAINT quota_reservations_logical_bytes_check CHECK ((logical_bytes >= 0))
);

CREATE TABLE public.quota_scopes (
    scope text CONSTRAINT quota_accounts_kind_not_null NOT NULL,
    scope_id uuid CONSTRAINT quota_accounts_id_not_null NOT NULL,
    used_bytes bigint DEFAULT 0 CONSTRAINT quota_accounts_used_bytes_not_null NOT NULL,
    reserved_bytes bigint DEFAULT 0 CONSTRAINT quota_accounts_reserved_bytes_not_null NOT NULL,
    inflight_bytes bigint DEFAULT 0 CONSTRAINT quota_accounts_inflight_bytes_not_null NOT NULL,
    object_count bigint DEFAULT 0 CONSTRAINT quota_accounts_object_count_not_null NOT NULL,
    bucket_count bigint DEFAULT 0 CONSTRAINT quota_accounts_bucket_count_not_null NOT NULL,
    logical_bytes_limit bigint,
    inflight_bytes_limit bigint,
    bucket_count_limit bigint,
    cached_bytes bigint DEFAULT 0 NOT NULL,
    cached_compressed boolean DEFAULT false NOT NULL,
    CONSTRAINT quota_accounts_bucket_count_check CHECK ((bucket_count >= 0)),
    CONSTRAINT quota_accounts_bucket_limit_check CHECK ((bucket_count_limit >= 0)),
    CONSTRAINT quota_accounts_byte_limit_check CHECK ((logical_bytes_limit >= 0)),
    CONSTRAINT quota_accounts_inflight_bytes_check CHECK ((inflight_bytes >= 0)),
    CONSTRAINT quota_accounts_inflight_limit_check CHECK ((inflight_bytes_limit >= 0)),
    CONSTRAINT quota_accounts_kind_check CHECK ((scope = ANY (ARRAY['project'::text, 'bucket'::text]))),
    CONSTRAINT quota_accounts_object_count_check CHECK ((object_count >= 0)),
    CONSTRAINT quota_accounts_reserved_bytes_check CHECK ((reserved_bytes >= 0)),
    CONSTRAINT quota_accounts_used_bytes_check CHECK ((used_bytes >= 0)),
    CONSTRAINT quota_scopes_cached_bytes_check CHECK ((cached_bytes >= 0))
);

CREATE TABLE public.quota_writes (
    stream_id uuid NOT NULL,
    reservation_id uuid NOT NULL,
    allocated_bytes bigint DEFAULT 0 NOT NULL,
    contribution_bytes bigint DEFAULT 0 NOT NULL,
    CONSTRAINT quota_writes_allocated_bytes_check CHECK ((allocated_bytes >= 0)),
    CONSTRAINT quota_writes_contribution_bytes_check CHECK ((contribution_bytes >= 0))
);

CREATE TABLE public.raw_page_groups (
    source_id uuid NOT NULL,
    group_no bigint NOT NULL,
    hashes bytea NOT NULL,
    CONSTRAINT raw_page_groups_group_no_check CHECK ((group_no >= 0)),
    CONSTRAINT raw_page_groups_hashes_check CHECK (((length(hashes) >= 32) AND (length(hashes) <= 8192))),
    CONSTRAINT raw_page_groups_hashes_check1 CHECK (((length(hashes) % 32) = 0))
);

CREATE TABLE public.raw_processing (
    stream_id uuid NOT NULL,
    source_id uuid NOT NULL,
    payload_revision bigint NOT NULL,
    content_hash bytea,
    source_revision bigint,
    token uuid,
    lease_expires_at timestamp with time zone,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    CONSTRAINT raw_processing_content_hash_check CHECK (((content_hash IS NULL) OR (octet_length(content_hash) = 32)))
);

CREATE TABLE public.raw_ranges (
    stream_id uuid NOT NULL,
    offset_bytes bigint NOT NULL,
    length bigint NOT NULL,
    source_id uuid NOT NULL,
    source_offset bigint DEFAULT 0 NOT NULL,
    CONSTRAINT raw_ranges_length_check CHECK ((length >= 0)),
    CONSTRAINT raw_ranges_offset_bytes_check CHECK ((offset_bytes >= 0)),
    CONSTRAINT raw_ranges_source_offset_check CHECK ((source_offset >= 0))
);

CREATE TABLE public.raw_sources (
    id uuid DEFAULT uuidv7() NOT NULL,
    storage_id uuid NOT NULL,
    owner_stream uuid,
    medium text DEFAULT 'local'::text NOT NULL,
    durability text DEFAULT 'durable'::text NOT NULL,
    boot_id uuid,
    state text DEFAULT 'writing'::text NOT NULL,
    size bigint DEFAULT 0 NOT NULL,
    digest bytea,
    content_hash bytea,
    upload_id text,
    revision bigint DEFAULT 1 NOT NULL,
    profile_revision bigint NOT NULL,
    quarantined_at timestamp with time zone,
    quarantine_code text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    unreferenced_at timestamp with time zone DEFAULT now() NOT NULL,
    pending_upload boolean DEFAULT false NOT NULL,
    processing_task uuid,
    page_count bigint,
    page_size bigint DEFAULT 1048576 NOT NULL,
    gc_retry_at timestamp with time zone,
    CONSTRAINT raw_source_page_size CHECK ((page_size = ANY (ARRAY[(262144)::bigint, (1048576)::bigint]))),
    CONSTRAINT raw_sources_check CHECK (((state <> 'ready'::text) OR (digest IS NOT NULL))),
    CONSTRAINT raw_sources_check1 CHECK (((medium = 'memory'::text) = (boot_id IS NOT NULL))),
    CONSTRAINT raw_sources_content_hash_check CHECK (((content_hash IS NULL) OR (octet_length(content_hash) = 32))),
    CONSTRAINT raw_sources_digest_check CHECK (((digest IS NULL) OR (octet_length(digest) = 16))),
    CONSTRAINT raw_sources_durability_check CHECK ((durability = ANY (ARRAY['durable'::text, 'buffered'::text, 'volatile'::text]))),
    CONSTRAINT raw_sources_medium_check CHECK ((medium = ANY (ARRAY['local'::text, 'memory'::text, 'shared'::text]))),
    CONSTRAINT raw_sources_page_count_check CHECK ((page_count >= 0)),
    CONSTRAINT raw_sources_profile_revision_check CHECK ((profile_revision > 0)),
    CONSTRAINT raw_sources_revision_check CHECK ((revision > 0)),
    CONSTRAINT raw_sources_size_check CHECK ((size >= 0)),
    CONSTRAINT raw_sources_state_check CHECK ((state = ANY (ARRAY['writing'::text, 'ready'::text, 'unavailable'::text, 'deleting'::text])))
);

CREATE TABLE public.raw_uploads (
    source_id uuid NOT NULL,
    token uuid,
    deduplicate boolean NOT NULL,
    background boolean NOT NULL,
    content_hash bytea,
    next_attempt_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    node_id uuid,
    lease_expires_at timestamp with time zone
);

CREATE TABLE public.redundancy_backlogs (
    id uuid NOT NULL,
    max_pending_keys integer NOT NULL,
    queued_keys integer DEFAULT 0 NOT NULL,
    CONSTRAINT redundancy_queue_capacity CHECK (((max_pending_keys >= 1) AND (max_pending_keys <= 1000000))),
    CONSTRAINT redundancy_queue_full CHECK ((queued_keys <= max_pending_keys)),
    CONSTRAINT redundancy_queue_nonnegative CHECK ((queued_keys >= 0))
);

CREATE TABLE public.redundancy_catalog (
    singleton boolean DEFAULT true NOT NULL,
    CONSTRAINT redundancy_catalog_singleton_check CHECK (singleton)
);

CREATE TABLE public.redundancy_links (
    id uuid NOT NULL,
    source_bucket uuid NOT NULL,
    target_bucket uuid,
    external_bucket uuid,
    target_prefix text NOT NULL COLLATE pg_catalog."C",
    source_domain bytea NOT NULL,
    source_space text NOT NULL COLLATE pg_catalog."C",
    target_domain bytea NOT NULL,
    target_space text NOT NULL COLLATE pg_catalog."C",
    settings jsonb NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    scan_credit integer DEFAULT 0 NOT NULL,
    state text DEFAULT 'preparing'::text NOT NULL,
    reconcile_prefix text DEFAULT ''::text NOT NULL COLLATE pg_catalog."C",
    reconciled_at timestamp with time zone,
    next_reconcile_at timestamp with time zone DEFAULT now() NOT NULL,
    synchronous boolean DEFAULT false NOT NULL,
    CONSTRAINT redundancy_links_check CHECK (((target_bucket IS NULL) <> (external_bucket IS NULL))),
    CONSTRAINT redundancy_links_check1 CHECK (((target_bucket IS NULL) OR (source_bucket <> target_bucket))),
    CONSTRAINT redundancy_links_check2 CHECK (((octet_length(target_prefix) <= 1024) AND (octet_length(reconcile_prefix) <= 1024))),
    CONSTRAINT redundancy_links_check3 CHECK (((NOT synchronous) OR (target_bucket IS NOT NULL))),
    CONSTRAINT redundancy_links_revision_check CHECK ((revision > 0)),
    CONSTRAINT redundancy_links_scan_credit_check CHECK (((scan_credit >= 0) AND (scan_credit <= 64))),
    CONSTRAINT redundancy_links_state_check CHECK ((state = ANY (ARRAY['preparing'::text, 'active'::text, 'reconciling'::text, 'catchup'::text, 'idle'::text, 'pausing'::text, 'paused'::text, 'removing'::text])))
);

CREATE TABLE public.replica_publications (
    id uuid NOT NULL,
    source_bucket uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    source_pin uuid,
    phase text DEFAULT 'admitted'::text NOT NULL,
    early_ack boolean DEFAULT false NOT NULL,
    intent jsonb,
    intent_hash bytea,
    result jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT replica_publications_intent_hash_check CHECK (((intent_hash IS NULL) OR (octet_length(intent_hash) = 32))),
    CONSTRAINT replica_publications_object_key_check CHECK (((octet_length(object_key) >= 1) AND (octet_length(object_key) <= 1024))),
    CONSTRAINT replica_publications_phase_check CHECK ((phase = ANY (ARRAY['admitted'::text, 'preparing'::text, 'published'::text, 'aborted'::text])))
);

CREATE TABLE public.replica_targets (
    publication_id uuid NOT NULL,
    link_id uuid NOT NULL,
    link_revision bigint NOT NULL,
    target_bucket uuid NOT NULL,
    target_key text NOT NULL COLLATE pg_catalog."C",
    storage_id uuid NOT NULL,
    profile_revision bigint NOT NULL,
    authority jsonb NOT NULL,
    permissions text NOT NULL,
    expected_version uuid,
    candidate uuid,
    task_id uuid,
    phase text DEFAULT 'admitted'::text NOT NULL,
    CONSTRAINT replica_targets_link_revision_check CHECK ((link_revision > 0)),
    CONSTRAINT replica_targets_phase_check CHECK ((phase = ANY (ARRAY['admitted'::text, 'preparing'::text, 'prepared'::text, 'published'::text, 'aborted'::text]))),
    CONSTRAINT replica_targets_profile_revision_check CHECK ((profile_revision > 0)),
    CONSTRAINT replica_targets_target_key_check CHECK (((octet_length(target_key) >= 1) AND (octet_length(target_key) <= 1024)))
);

CREATE TABLE public.runtime_samples (
    sampled_at timestamp with time zone CONSTRAINT runtime_history_at_not_null NOT NULL,
    data jsonb CONSTRAINT runtime_history_data_not_null NOT NULL
);

CREATE TABLE public.runtime_settings (
    section text NOT NULL,
    value jsonb NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_by_user_id uuid,
    CONSTRAINT runtime_settings_revision_check CHECK ((revision > 0)),
    CONSTRAINT runtime_settings_section_check CHECK ((section = ANY (ARRAY['web'::text, 'requests'::text, 'uploads'::text, 'metrics'::text, 'maintenance'::text, 'io'::text]))),
    CONSTRAINT runtime_settings_value_check CHECK ((jsonb_typeof(value) = 'object'::text))
);

CREATE TABLE public.s3_credential_grants (
    access_key text CONSTRAINT grants_access_key_not_null NOT NULL,
    bucket_id uuid CONSTRAINT grants_bucket_id_not_null NOT NULL,
    actions text[] CONSTRAINT grants_actions_not_null NOT NULL,
    CONSTRAINT grants_actions_check CHECK ((actions <@ ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text, 'bucket.settings'::text, 'storage.inspect'::text, 'object.versions.list'::text, 'object.versions.read'::text, 'object.versions.delete'::text, 'object.versions.restore'::text]))
);

CREATE TABLE public.s3_credentials (
    access_key_id text CONSTRAINT credentials_access_key_not_null NOT NULL,
    secret_encrypted bytea CONSTRAINT credentials_secret_encrypted_not_null NOT NULL,
    enabled boolean DEFAULT true CONSTRAINT credentials_enabled_not_null NOT NULL,
    created_at timestamp with time zone DEFAULT now() CONSTRAINT credentials_created_at_not_null NOT NULL,
    project_id uuid DEFAULT '00000000-0000-0000-0000-000000000001'::uuid CONSTRAINT credentials_project_id_not_null NOT NULL,
    authorization_revision bigint DEFAULT 0 CONSTRAINT credentials_authorization_revision_not_null NOT NULL,
    label text DEFAULT ''::text CONSTRAINT credentials_label_not_null NOT NULL,
    expires_at timestamp with time zone,
    last_used_at timestamp with time zone,
    created_by uuid,
    CONSTRAINT credentials_label_check CHECK ((octet_length(label) <= 128))
);

CREATE TABLE public.session_refresh_tokens (
    id uuid DEFAULT uuidv7() NOT NULL,
    session_id uuid NOT NULL,
    family_id uuid NOT NULL,
    token_hash bytea NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    revoked_at timestamp with time zone,
    replaced_by uuid,
    CONSTRAINT session_refresh_tokens_token_hash_check CHECK ((octet_length(token_hash) = 32))
);

CREATE TABLE public.sessions (
    token_hash bytea NOT NULL,
    user_id uuid NOT NULL,
    csrf_hash bytea NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    id uuid DEFAULT uuidv7() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    reauthenticated_at timestamp with time zone DEFAULT now() NOT NULL,
    auth_revision bigint DEFAULT 0 NOT NULL,
    user_agent text DEFAULT ''::text NOT NULL,
    CONSTRAINT sessions_csrf_hash_check CHECK ((octet_length(csrf_hash) = 32)),
    CONSTRAINT sessions_token_hash_check CHECK ((octet_length(token_hash) = 32)),
    CONSTRAINT sessions_user_agent_check CHECK ((octet_length(user_agent) <= 512))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.setup_tokens (
    singleton boolean DEFAULT true CONSTRAINT manage_setup_singleton_not_null NOT NULL,
    token_hash bytea CONSTRAINT manage_setup_token_hash_not_null NOT NULL,
    created_at timestamp with time zone DEFAULT now() CONSTRAINT manage_setup_created_at_not_null NOT NULL,
    expires_at timestamp with time zone DEFAULT (now() + '01:00:00'::interval) CONSTRAINT admin_setup_expires_at_not_null NOT NULL,
    CONSTRAINT manage_setup_singleton_check CHECK (singleton),
    CONSTRAINT manage_setup_token_hash_check CHECK ((octet_length(token_hash) = 32))
);

CREATE TABLE public.staging_objects (
    storage_id uuid NOT NULL,
    object_key text NOT NULL,
    bytes bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    gc_retry_at timestamp with time zone,
    CONSTRAINT staging_objects_bytes_check CHECK ((bytes > 0))
);

CREATE TABLE public.storage_backup_discards (
    media_id uuid NOT NULL,
    fragment_id uuid NOT NULL,
    receipt jsonb NOT NULL,
    ready_at bigint NOT NULL,
    token uuid,
    removed boolean DEFAULT false NOT NULL,
    witness_media uuid NOT NULL
);

CREATE TABLE public.storage_backup_files (
    backup_id uuid NOT NULL,
    sequence bigint NOT NULL,
    shard smallint NOT NULL,
    media_id uuid NOT NULL,
    receipt jsonb NOT NULL,
    verified_at bigint
);

CREATE TABLE public.storage_backup_moves (
    job_id uuid NOT NULL,
    backup_id uuid NOT NULL,
    sequence integer NOT NULL,
    shard integer NOT NULL,
    receipt jsonb NOT NULL,
    copied boolean DEFAULT false NOT NULL,
    removed boolean DEFAULT false NOT NULL
);

CREATE TABLE public.storage_backup_scans (
    cluster_id uuid NOT NULL,
    after_id uuid NOT NULL,
    verify_since bigint DEFAULT 0 NOT NULL,
    through_id uuid DEFAULT '00000000-0000-0000-0000-000000000000'::uuid NOT NULL,
    last_served bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.storage_backups (
    id uuid NOT NULL,
    operation uuid NOT NULL,
    ordinal smallint NOT NULL,
    verify_since bigint DEFAULT 0 NOT NULL,
    storage_group character varying(128),
    created_at bigint NOT NULL,
    verified_at bigint,
    CONSTRAINT storage_backup_bounds CHECK (((ordinal >= 0) AND (ordinal < 256)))
);

CREATE TABLE public.storage_cluster_history (
    cluster_id uuid NOT NULL,
    revision bigint NOT NULL,
    manifest jsonb NOT NULL,
    digest text NOT NULL,
    CONSTRAINT storage_cluster_history_digest_check CHECK ((length(digest) = 64)),
    CONSTRAINT storage_cluster_history_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.storage_cluster_lock (
    id integer NOT NULL,
    CONSTRAINT storage_cluster_lock_id_check CHECK ((id = 1))
);

CREATE TABLE public.storage_cluster_runs (
    id uuid NOT NULL,
    cluster_id uuid NOT NULL,
    media_id uuid,
    revision bigint NOT NULL,
    layout jsonb NOT NULL,
    kind text NOT NULL,
    state text NOT NULL,
    cursor_id uuid NOT NULL,
    ceiling uuid NOT NULL,
    check_token uuid,
    lease_until bigint DEFAULT 0 NOT NULL,
    checked bigint DEFAULT 0 NOT NULL,
    byte_count bigint DEFAULT 0 NOT NULL,
    bytes_per_second bigint NOT NULL,
    last_error text,
    backup_group text,
    CONSTRAINT storage_run_kind CHECK ((kind = ANY (ARRAY['rebuild'::text, 'scrub'::text, 'sync'::text]))),
    CONSTRAINT storage_run_state CHECK ((state = ANY (ARRAY['objects'::text, 'snapshots'::text, 'completed'::text, 'cancelled'::text])))
);

CREATE TABLE public.storage_clusters (
    id uuid NOT NULL,
    name text NOT NULL,
    revision bigint NOT NULL,
    policy jsonb NOT NULL,
    manifest jsonb NOT NULL,
    allocation_group uuid,
    CONSTRAINT storage_clusters_name_check CHECK (((octet_length(name) >= 1) AND (octet_length(name) <= 128))),
    CONSTRAINT storage_clusters_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.storage_devices (
    media_id uuid NOT NULL,
    node_id uuid NOT NULL,
    cluster_id uuid,
    observed_at bigint NOT NULL,
    announcement jsonb NOT NULL
);

CREATE TABLE public.storage_fragments (
    id uuid NOT NULL,
    operation uuid NOT NULL,
    media_id uuid NOT NULL,
    sequence bigint NOT NULL,
    copy_index integer NOT NULL,
    shard_index integer NOT NULL,
    header bytea NOT NULL,
    file_bytes bigint NOT NULL,
    required boolean NOT NULL,
    root bytea,
    commitment bytea,
    deleted boolean DEFAULT false NOT NULL,
    CONSTRAINT storage_fragment_copy CHECK (((copy_index >= 0) AND (copy_index <= 255))),
    CONSTRAINT storage_fragment_header CHECK ((octet_length(header) = 320)),
    CONSTRAINT storage_fragment_receipt CHECK ((((root IS NULL) AND (commitment IS NULL)) OR ((root IS NOT NULL) AND (commitment IS NOT NULL) AND (octet_length(root) = 32) AND (octet_length(commitment) = 32)))),
    CONSTRAINT storage_fragment_sequence CHECK (((sequence >= 0) AND (sequence <= '4294967295'::bigint))),
    CONSTRAINT storage_fragment_shard CHECK (((shard_index >= 0) AND (shard_index <= 255))),
    CONSTRAINT storage_fragment_size CHECK ((file_bytes >= 432))
);

CREATE TABLE public.storage_journal_publications (
    id uuid NOT NULL,
    namespace_id uuid NOT NULL,
    cluster_id uuid NOT NULL,
    revision bigint NOT NULL,
    manifest_revision bigint NOT NULL,
    proof jsonb NOT NULL,
    settled boolean DEFAULT false NOT NULL,
    CONSTRAINT storage_journal_publications_manifest_revision_check CHECK ((manifest_revision > 0)),
    CONSTRAINT storage_journal_publications_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.storage_journal_receipts (
    namespace_id uuid NOT NULL,
    media_id uuid NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT storage_journal_receipts_revision_check CHECK ((revision >= 0))
);

CREATE TABLE public.storage_journal_sources (
    operation uuid NOT NULL,
    namespace_id uuid NOT NULL,
    path text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    allocated_revision bigint DEFAULT 0 NOT NULL,
    cursor_id uuid NOT NULL,
    file_id uuid,
    published_revision bigint DEFAULT 0 NOT NULL,
    CONSTRAINT storage_journal_sources_allocated_revision_check CHECK ((allocated_revision >= 0)),
    CONSTRAINT storage_journal_sources_published_revision_check CHECK ((published_revision >= 0)),
    CONSTRAINT storage_journal_sources_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.storage_maintenance (
    storage_id uuid NOT NULL,
    policy text NOT NULL,
    last_scheduled_at timestamp with time zone NOT NULL
);

CREATE TABLE public.storage_member_moves (
    id uuid NOT NULL,
    cluster_id uuid NOT NULL,
    group_id uuid NOT NULL,
    source_media uuid NOT NULL,
    target_media uuid NOT NULL,
    state text NOT NULL,
    created_at bigint NOT NULL,
    checked_at bigint DEFAULT 0 NOT NULL,
    bytes_per_second bigint NOT NULL,
    handoff_operation uuid,
    interrupted boolean DEFAULT false NOT NULL,
    copy_token uuid,
    io_only_until bigint DEFAULT 0 NOT NULL,
    CONSTRAINT storage_move_members CHECK (((source_media <> target_media) AND (bytes_per_second > 0))),
    CONSTRAINT storage_move_state CHECK ((state = ANY (ARRAY['moving'::text, 'paused'::text, 'reverting'::text, 'cleaning'::text, 'undo_cleanup'::text, 'completed'::text, 'cancelled'::text])))
);

CREATE TABLE public.storage_object_writes (
    operation uuid NOT NULL,
    owner uuid NOT NULL,
    condition jsonb NOT NULL,
    previous uuid
);

CREATE TABLE public.storage_objects (
    namespace_id uuid NOT NULL,
    payload_id uuid NOT NULL,
    path_hash bytea NOT NULL,
    path text NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    head uuid,
    pending uuid,
    modified bigint DEFAULT 0 NOT NULL,
    CONSTRAINT storage_object_path_size CHECK ((octet_length(path) <= 1024)),
    CONSTRAINT storage_objects_path_hash_check CHECK ((octet_length(path_hash) = 32)),
    CONSTRAINT storage_objects_revision_check CHECK ((revision >= 0))
);

CREATE TABLE public.storage_payloads (
    operation uuid NOT NULL,
    namespace_id uuid NOT NULL,
    payload_id uuid NOT NULL,
    revision bigint NOT NULL,
    cluster_id uuid NOT NULL,
    intent jsonb NOT NULL,
    state text DEFAULT 'prepared'::text NOT NULL,
    write_until bigint DEFAULT 0 NOT NULL,
    protected_until bigint DEFAULT 0 NOT NULL,
    collect_after bigint DEFAULT 0 NOT NULL,
    collect_cursor uuid,
    collect_token uuid,
    CONSTRAINT storage_payload_protection CHECK ((protected_until >= 0)),
    CONSTRAINT storage_payload_revision CHECK ((revision > 0)),
    CONSTRAINT storage_payload_state CHECK ((state = ANY (ARRAY['prepared'::text, 'published'::text, 'retired'::text]))),
    CONSTRAINT storage_payloads_collect_after_check CHECK ((collect_after >= 0))
);

CREATE TABLE public.storage_permits (
    token uuid CONSTRAINT store_permits_token_not_null NOT NULL,
    storage_id uuid CONSTRAINT store_permits_store_id_not_null NOT NULL,
    direction text CONSTRAINT store_permits_direction_not_null NOT NULL,
    holder_id uuid CONSTRAINT store_permits_holder_not_null NOT NULL,
    acquired_at timestamp with time zone DEFAULT now() CONSTRAINT store_permits_acquired_at_not_null NOT NULL,
    expires_at timestamp with time zone CONSTRAINT store_permits_expires_at_not_null NOT NULL,
    CONSTRAINT storage_permits_direction_check CHECK ((direction = ANY (ARRAY['read'::text, 'upload'::text, 'control'::text, 'pack'::text, 'integrity'::text, 'maintenance'::text, 'migration'::text, 'staging'::text])))
);

CREATE TABLE public.storage_profiles (
    storage_id uuid NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    connect_timeout text DEFAULT '5s'::text NOT NULL,
    request_timeout text DEFAULT '30s'::text NOT NULL,
    max_retries integer DEFAULT 3 NOT NULL,
    retry_timeout text DEFAULT '120s'::text NOT NULL,
    priority_aging text DEFAULT '30s'::text NOT NULL,
    min_storage_duration text DEFAULT '0s'::text NOT NULL,
    unreferenced_grace text DEFAULT '48h'::text NOT NULL,
    deleted_chunk_retention text DEFAULT '7d'::text NOT NULL,
    upload_retention text DEFAULT '24h'::text NOT NULL,
    cache_enabled boolean DEFAULT false NOT NULL,
    cache_soft_limit text,
    cache_entries bigint,
    upload_cache boolean DEFAULT false NOT NULL,
    upload_cache_size text,
    compression_enabled boolean DEFAULT false NOT NULL,
    compression_strategy text DEFAULT 'always'::text NOT NULL,
    compression_level integer DEFAULT 6 NOT NULL,
    compression_sample_level integer DEFAULT 3 NOT NULL,
    compression_min_savings_percent integer DEFAULT 2 NOT NULL,
    compression_min_savings_bytes bigint DEFAULT 256 NOT NULL,
    pack_enabled boolean DEFAULT false NOT NULL,
    pack_max_size text DEFAULT '32MiB'::text NOT NULL,
    pack_upload_flush_timeout text DEFAULT '60s'::text NOT NULL,
    pack_interval text DEFAULT '1h'::text NOT NULL,
    pack_reuse_interval text DEFAULT '5m'::text NOT NULL,
    pack_reclaim_interval text DEFAULT '30m'::text NOT NULL,
    pack_repack_interval text DEFAULT '24h'::text NOT NULL,
    pack_repack_cooldown text DEFAULT '1h'::text NOT NULL,
    pack_reclaim_min_savings_bytes text DEFAULT '4MiB'::text NOT NULL,
    pack_range_enabled boolean DEFAULT true NOT NULL,
    pack_range_interval text DEFAULT '15m'::text NOT NULL,
    pack_range_window text DEFAULT '24h'::text NOT NULL,
    pack_range_min_downloads integer DEFAULT 8 NOT NULL,
    pack_range_min_savings_percent integer DEFAULT 50 NOT NULL,
    pack_range_min_savings_bytes text DEFAULT '64MiB'::text NOT NULL,
    pack_range_repack_after text DEFAULT '30d'::text NOT NULL,
    pack_range_repack_window text DEFAULT '7d'::text NOT NULL,
    pack_range_repack_retry_interval text DEFAULT '7d'::text NOT NULL,
    pack_concurrency integer DEFAULT 1 NOT NULL,
    integrity_concurrency integer DEFAULT 1 NOT NULL,
    integrity_rps bigint,
    integrity_bandwidth text,
    integrity_batch_timeout text DEFAULT '30s'::text NOT NULL,
    read_concurrency integer,
    upload_concurrency integer,
    control_concurrency integer,
    pack_byte_budget text,
    integrity_byte_budget text,
    maintenance_concurrency integer,
    maintenance_byte_budget text,
    migration_concurrency integer,
    migration_byte_budget text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    cdc_enabled boolean DEFAULT true NOT NULL,
    deduplication_enabled boolean DEFAULT false NOT NULL,
    multipart_idle_timeout text DEFAULT '24h'::text NOT NULL,
    min_free_space text,
    write_processing text DEFAULT 'inline'::text NOT NULL,
    upload_cache_overflow text DEFAULT 'fallback'::text NOT NULL,
    write_durability text DEFAULT 'durable'::text NOT NULL,
    write_flush_interval bigint DEFAULT 0 NOT NULL,
    write_backlog_max_age bigint DEFAULT 300 NOT NULL,
    background_scheduling text DEFAULT 'balanced'::text NOT NULL,
    public_cache_validation text DEFAULT 'strict'::text NOT NULL,
    public_cache_refresh_interval text DEFAULT '1s'::text NOT NULL,
    public_cache_max_age text DEFAULT '5s'::text NOT NULL,
    read_source_validation text DEFAULT 'strict'::text NOT NULL,
    source_validation_max_age text DEFAULT '5s'::text NOT NULL,
    read_integrity text DEFAULT 'inline'::text NOT NULL,
    file_delivery text DEFAULT 'application'::text NOT NULL,
    file_delivery_prefix text,
    cors_cache_enabled boolean DEFAULT false NOT NULL,
    http_compression_enabled boolean DEFAULT true NOT NULL,
    relay_region text,
    CONSTRAINT storage_background_scheduling CHECK ((background_scheduling = ANY (ARRAY['balanced'::text, 'foreground'::text]))),
    CONSTRAINT storage_delivery_prefix CHECK ((((file_delivery = 'application'::text) AND (file_delivery_prefix IS NULL)) OR ((file_delivery <> 'application'::text) AND (file_delivery_prefix IS NOT NULL)))),
    CONSTRAINT storage_file_delivery CHECK ((file_delivery = ANY (ARRAY['application'::text, 'x_accel_redirect'::text, 'x_sendfile'::text]))),
    CONSTRAINT storage_profiles_cache_entries_check CHECK (((cache_entries IS NULL) OR (cache_entries > 0))),
    CONSTRAINT storage_profiles_compression_min_savings_bytes_check CHECK ((compression_min_savings_bytes >= 0)),
    CONSTRAINT storage_profiles_compression_min_savings_percent_check CHECK (((compression_min_savings_percent >= 0) AND (compression_min_savings_percent <= 100))),
    CONSTRAINT storage_profiles_compression_strategy_check CHECK ((compression_strategy = ANY (ARRAY['never'::text, 'always'::text, 'sample'::text]))),
    CONSTRAINT storage_profiles_control_concurrency_check CHECK (((control_concurrency IS NULL) OR (control_concurrency > 0))),
    CONSTRAINT storage_profiles_integrity_concurrency_check CHECK ((integrity_concurrency > 0)),
    CONSTRAINT storage_profiles_integrity_rps_check CHECK (((integrity_rps IS NULL) OR (integrity_rps > 0))),
    CONSTRAINT storage_profiles_maintenance_concurrency_check CHECK (((maintenance_concurrency IS NULL) OR (maintenance_concurrency > 0))),
    CONSTRAINT storage_profiles_max_retries_check CHECK (((max_retries >= 0) AND (max_retries <= 100))),
    CONSTRAINT storage_profiles_migration_concurrency_check CHECK (((migration_concurrency IS NULL) OR (migration_concurrency > 0))),
    CONSTRAINT storage_profiles_pack_concurrency_check CHECK ((pack_concurrency > 0)),
    CONSTRAINT storage_profiles_pack_range_min_downloads_check CHECK ((pack_range_min_downloads > 0)),
    CONSTRAINT storage_profiles_pack_range_min_savings_percent_check CHECK (((pack_range_min_savings_percent >= 1) AND (pack_range_min_savings_percent <= 100))),
    CONSTRAINT storage_profiles_read_concurrency_check CHECK (((read_concurrency IS NULL) OR (read_concurrency > 0))),
    CONSTRAINT storage_profiles_revision_check CHECK ((revision > 0)),
    CONSTRAINT storage_profiles_upload_concurrency_check CHECK (((upload_concurrency IS NULL) OR (upload_concurrency > 0))),
    CONSTRAINT storage_profiles_write_durability_check CHECK ((write_durability = ANY (ARRAY['durable'::text, 'buffered'::text, 'volatile'::text]))),
    CONSTRAINT storage_public_cache_validation CHECK ((public_cache_validation = ANY (ARRAY['strict'::text, 'background'::text]))),
    CONSTRAINT storage_read_integrity CHECK ((read_integrity = ANY (ARRAY['inline'::text, 'background'::text, 'off'::text]))),
    CONSTRAINT storage_source_validation CHECK ((read_source_validation = ANY (ARRAY['strict'::text, 'background'::text]))),
    CONSTRAINT storage_upload_overflow_check CHECK ((upload_cache_overflow = ANY (ARRAY['fallback'::text, 'reject'::text])))
);

CREATE TABLE public.storage_rate_state (
    storage_id uuid NOT NULL,
    metric text NOT NULL,
    tokens numeric(30,6) DEFAULT 0 NOT NULL,
    replenished_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT storage_rate_state_metric_check CHECK ((metric = ANY (ARRAY['integrity_rps'::text, 'integrity_bandwidth'::text]))),
    CONSTRAINT storage_rate_state_tokens_check CHECK ((tokens >= (0)::numeric))
);

CREATE TABLE public.storage_recovery_catalogs (
    id uuid NOT NULL,
    namespace_id uuid NOT NULL,
    anchor jsonb NOT NULL,
    publication jsonb,
    indexed_revision bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.storage_recovery_cursors (
    catalog uuid NOT NULL,
    media uuid NOT NULL,
    scope text NOT NULL,
    revision bigint NOT NULL,
    cursor_value jsonb NOT NULL,
    batch_hash bytea NOT NULL,
    CONSTRAINT storage_recovery_cursor_hash CHECK ((octet_length(batch_hash) = 32)),
    CONSTRAINT storage_recovery_cursor_revision CHECK ((revision > 0))
);

CREATE TABLE public.storage_recovery_entries (
    catalog uuid NOT NULL,
    category smallint NOT NULL,
    owner_id uuid NOT NULL,
    id uuid NOT NULL,
    "position" bigint NOT NULL,
    content_hash bytea NOT NULL,
    encoded_bytes integer NOT NULL,
    content jsonb NOT NULL,
    CONSTRAINT storage_recovery_entry_category CHECK (((category >= 0) AND (category <= 6))),
    CONSTRAINT storage_recovery_entry_hash CHECK ((octet_length(content_hash) = 32)),
    CONSTRAINT storage_recovery_entry_position CHECK (("position" >= 0)),
    CONSTRAINT storage_recovery_entry_size CHECK (((encoded_bytes >= 1) AND (encoded_bytes <= 8388608)))
);

CREATE TABLE public.storage_recovery_files (
    catalog uuid NOT NULL,
    operation uuid NOT NULL,
    path_hash bytea NOT NULL,
    path text NOT NULL,
    publication_revision bigint NOT NULL,
    through_sequence bigint NOT NULL,
    retired boolean DEFAULT false NOT NULL,
    part jsonb NOT NULL,
    decoded jsonb,
    CONSTRAINT storage_recovery_file_hash CHECK ((octet_length(path_hash) = 32)),
    CONSTRAINT storage_recovery_file_revision CHECK ((publication_revision > 0)),
    CONSTRAINT storage_recovery_file_sequence CHECK ((through_sequence >= 0))
);

CREATE TABLE public.storage_recovery_objects (
    catalog uuid NOT NULL,
    path_hash bytea NOT NULL,
    path text NOT NULL,
    revision bigint NOT NULL,
    published boolean NOT NULL,
    intent jsonb NOT NULL
);

CREATE TABLE public.storage_recovery_shards (
    catalog uuid NOT NULL,
    operation uuid NOT NULL,
    sequence bigint NOT NULL,
    copy_index smallint NOT NULL,
    shard_index smallint NOT NULL,
    receipt jsonb NOT NULL
);

CREATE TABLE public.storage_repairs (
    id uuid NOT NULL,
    operation uuid NOT NULL,
    sequence bigint NOT NULL,
    original_receipt jsonb NOT NULL,
    candidate_id uuid,
    candidate jsonb,
    state character varying(16) DEFAULT 'queued'::character varying NOT NULL,
    original_removed boolean DEFAULT false NOT NULL,
    candidate_removed boolean DEFAULT false NOT NULL,
    protected_until bigint DEFAULT 0 NOT NULL,
    collecting boolean DEFAULT false NOT NULL,
    CONSTRAINT storage_repair_state CHECK (((state)::text = ANY (ARRAY['queued'::text, 'healthy'::text, 'writing'::text, 'installed'::text]))),
    CONSTRAINT storage_repairs_protected_until_check CHECK ((protected_until >= 0))
);

CREATE TABLE public.storage_reservations (
    operation uuid NOT NULL,
    media_id uuid NOT NULL,
    cluster_id uuid NOT NULL,
    bytes bigint NOT NULL,
    accounting_boot uuid,
    accounting_revision bigint DEFAULT 0 NOT NULL,
    complete boolean DEFAULT false NOT NULL,
    CONSTRAINT storage_reservations_accounting_revision_check CHECK ((accounting_revision >= 0)),
    CONSTRAINT storage_reservations_bytes_check CHECK ((bytes > 0))
);

CREATE TABLE public.storage_run_snapshots (
    run_id uuid NOT NULL,
    storage_id uuid NOT NULL,
    snapshot_id uuid NOT NULL
);

CREATE TABLE public.storages (
    id uuid DEFAULT uuidv7() CONSTRAINT storage_targets_id_not_null NOT NULL,
    name text CONSTRAINT storage_targets_name_not_null NOT NULL,
    type text CONSTRAINT storage_targets_type_not_null NOT NULL,
    path text,
    endpoint_url text,
    remote_bucket_name text,
    region text,
    prefix text DEFAULT ''::text CONSTRAINT storage_targets_prefix_not_null NOT NULL,
    access_key_encrypted bytea,
    secret_key_encrypted bytea,
    settings jsonb DEFAULT '{}'::jsonb CONSTRAINT storage_targets_settings_not_null NOT NULL,
    identity_marker jsonb DEFAULT '{}'::jsonb CONSTRAINT storage_targets_metadata_not_null NOT NULL,
    enabled boolean DEFAULT true CONSTRAINT storage_targets_enabled_not_null NOT NULL,
    created_at timestamp with time zone DEFAULT now() CONSTRAINT storage_targets_created_at_not_null NOT NULL,
    updated_at timestamp with time zone DEFAULT now() CONSTRAINT storage_targets_updated_at_not_null NOT NULL,
    read_concurrency integer,
    upload_concurrency integer,
    control_concurrency integer,
    block_key_id uuid,
    cluster_id uuid,
    gc_next_kind smallint DEFAULT 0 NOT NULL,
    CONSTRAINT storage_targets_check CHECK ((((type = 'local'::text) AND (cluster_id IS NULL) AND (path IS NOT NULL) AND (endpoint_url IS NULL) AND (remote_bucket_name IS NULL) AND (region IS NULL) AND (access_key_encrypted IS NULL) AND (secret_key_encrypted IS NULL)) OR ((type = 's3'::text) AND (cluster_id IS NULL) AND (path IS NULL) AND (endpoint_url IS NOT NULL) AND (remote_bucket_name IS NOT NULL) AND (region IS NOT NULL) AND (access_key_encrypted IS NOT NULL) AND (secret_key_encrypted IS NOT NULL)) OR ((type = 'mokyu'::text) AND (cluster_id IS NOT NULL) AND (path IS NULL) AND (endpoint_url IS NULL) AND (remote_bucket_name IS NULL) AND (region IS NULL) AND (access_key_encrypted IS NULL) AND (secret_key_encrypted IS NULL) AND (prefix = ''::text)))),
    CONSTRAINT storage_targets_name_check CHECK (((octet_length(name) >= 1) AND (octet_length(name) <= 128))),
    CONSTRAINT storage_targets_type_check CHECK ((type = ANY (ARRAY['local'::text, 's3'::text, 'mokyu'::text]))),
    CONSTRAINT stores_control_concurrency_check CHECK (((control_concurrency IS NULL) OR (control_concurrency > 0))),
    CONSTRAINT stores_current_block_key CHECK (((block_key_id IS NULL) OR (block_key_id <> '00000000-0000-0000-0000-000000000000'::uuid))),
    CONSTRAINT stores_read_concurrency_check CHECK (((read_concurrency IS NULL) OR (read_concurrency > 0))),
    CONSTRAINT stores_upload_concurrency_check CHECK (((upload_concurrency IS NULL) OR (upload_concurrency > 0)))
);

CREATE TABLE public.stream_leases (
    id uuid DEFAULT uuidv7() NOT NULL,
    stream_id uuid NOT NULL,
    lease_type text NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT stream_leases_lease_type_check CHECK ((lease_type = ANY (ARRAY['read'::text, 'write'::text])))
);

CREATE TABLE public.streams (
    id uuid DEFAULT uuidv7() NOT NULL,
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    stream_type text CONSTRAINT streams_kind_not_null NOT NULL,
    state text NOT NULL,
    size bigint DEFAULT 0 NOT NULL,
    etag text DEFAULT ''::text NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    public_read boolean DEFAULT false NOT NULL,
    checksums jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    touched_at timestamp with time zone DEFAULT now() NOT NULL,
    upload_cache_bypass boolean DEFAULT false NOT NULL,
    write_authorization jsonb DEFAULT '{"principal": {"kind": "local"}, "resources": {}}'::jsonb NOT NULL,
    owner_task_id uuid,
    owner_lease_token uuid,
    http_compression jsonb DEFAULT '{}'::jsonb NOT NULL,
    payload_type text DEFAULT 'chunks'::text NOT NULL,
    payload_revision bigint DEFAULT 1 NOT NULL,
    publication_id uuid,
    CONSTRAINT streams_kind_check CHECK ((stream_type = ANY (ARRAY['object'::text, 'part'::text]))),
    CONSTRAINT streams_payload_revision_check CHECK ((payload_revision > 0)),
    CONSTRAINT streams_payload_type_check CHECK ((payload_type = ANY (ARRAY['chunks'::text, 'raw'::text]))),
    CONSTRAINT streams_size_check CHECK ((size >= 0)),
    CONSTRAINT streams_state_check CHECK ((state = ANY (ARRAY['writing'::text, 'ready'::text, 'retired'::text, 'abandoned'::text])))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.tasks (
    id uuid DEFAULT uuidv7() NOT NULL,
    task_type text CONSTRAINT tasks_kind_not_null NOT NULL,
    bucket_id uuid,
    state text NOT NULL,
    cursor text,
    processed bigint DEFAULT 0 NOT NULL,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    created_by_label text DEFAULT 'Unknown'::text CONSTRAINT tasks_created_by_not_null NOT NULL,
    source text DEFAULT 'unknown'::text NOT NULL,
    started_at timestamp with time zone,
    lease_node_id uuid,
    lease_token uuid,
    lease_expires_at timestamp with time zone,
    parent_task_id uuid,
    execution_scope text DEFAULT 'cluster'::text NOT NULL,
    target_node_id uuid,
    batch_total bigint,
    batch_completed bigint DEFAULT 0 NOT NULL,
    CONSTRAINT tasks_state_check CHECK ((state = ANY (ARRAY['queued'::text, 'running'::text, 'paused'::text, 'completed'::text, 'failed'::text]))),
    CONSTRAINT tasks_task_type_check CHECK ((task_type = ANY (ARRAY['purge'::text, 'sweep'::text, 'integrity'::text, 'pack'::text, 'unpack'::text, 'upload'::text, 'cache_flush'::text, 'gc'::text, 'cleanup'::text, 'storage_migration'::text, 'rewrite'::text, 'usage'::text])))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.tier_locations (
    unit smallint NOT NULL,
    physical_id uuid NOT NULL,
    home_storage uuid NOT NULL,
    storage_id uuid NOT NULL,
    address uuid NOT NULL,
    generation bigint NOT NULL,
    material jsonb NOT NULL,
    block_key_id uuid,
    stored_bytes bigint NOT NULL,
    activated_at bigint NOT NULL,
    pressure_seconds bigint NOT NULL,
    pressure_since bigint DEFAULT 0 NOT NULL,
    origin_reads bigint DEFAULT 0 NOT NULL,
    CONSTRAINT tier_location_generation CHECK ((generation > 0)),
    CONSTRAINT tier_location_pressure CHECK (((pressure_seconds > 0) AND (origin_reads >= 0))),
    CONSTRAINT tier_location_size CHECK ((stored_bytes >= 0)),
    CONSTRAINT tier_location_unit CHECK (((unit >= 0) AND (unit <= 2)))
);

CREATE TABLE public.tier_moves (
    id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    unit smallint NOT NULL,
    physical_id uuid NOT NULL,
    policy_revision bigint NOT NULL,
    source_generation bigint NOT NULL,
    source_storage uuid NOT NULL,
    source_address uuid NOT NULL,
    source_material jsonb NOT NULL,
    source_stamp bytea NOT NULL,
    source_key uuid,
    source_bytes bigint NOT NULL,
    target_storage uuid NOT NULL,
    target_address uuid NOT NULL,
    target_material jsonb,
    target_key uuid,
    target_bytes bigint,
    receipt bytea,
    checkpoint jsonb,
    phase text NOT NULL,
    queued_at bigint NOT NULL,
    retire_after bigint DEFAULT 0 NOT NULL,
    CONSTRAINT tier_move_distinct CHECK (((source_storage <> target_storage) AND (source_address <> target_address))),
    CONSTRAINT tier_move_generation CHECK (((source_generation >= 0) AND (policy_revision > 0))),
    CONSTRAINT tier_move_phase CHECK ((phase = ANY (ARRAY['copying'::text, 'verified'::text, 'retiring'::text, 'discarding'::text]))),
    CONSTRAINT tier_move_size CHECK (((source_bytes >= 0) AND ((target_bytes IS NULL) OR (target_bytes >= 0)))),
    CONSTRAINT tier_move_unit CHECK (((unit >= 0) AND (unit <= 2)))
);

CREATE TABLE public.tier_scans (
    bucket_id uuid NOT NULL,
    revision bigint NOT NULL,
    unit smallint NOT NULL,
    after_id uuid NOT NULL,
    next_scan bigint NOT NULL,
    CONSTRAINT tier_scan_revision CHECK ((revision > 0)),
    CONSTRAINT tier_scan_unit CHECK (((unit >= 0) AND (unit <= 2)))
);

CREATE TABLE public.time_restore_items (
    plan_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    target_key text NOT NULL COLLATE pg_catalog."C",
    source_stream uuid,
    target_changed boolean DEFAULT false NOT NULL,
    expected_stream uuid,
    item_state text NOT NULL,
    failed_attempts integer DEFAULT 0 NOT NULL,
    failure_code text,
    CONSTRAINT time_restore_items_item_state_check CHECK ((item_state = ANY (ARRAY['add'::text, 'replace'::text, 'remove'::text, 'skip'::text, 'missing'::text, 'done'::text, 'conflict'::text])))
);

CREATE TABLE public.time_restore_plans (
    id uuid NOT NULL,
    source_bucket uuid NOT NULL,
    target_bucket uuid NOT NULL,
    worker_token uuid,
    lease_until_us bigint DEFAULT 0 NOT NULL,
    request_json text NOT NULL,
    owner_json text NOT NULL,
    digest text NOT NULL,
    cut_seq bigint NOT NULL,
    at_us bigint NOT NULL,
    expires_us bigint NOT NULL,
    phase text NOT NULL,
    CONSTRAINT time_restore_plans_phase_check CHECK ((phase = ANY (ARRAY['preview'::text, 'running'::text, 'done'::text, 'expired'::text])))
);

CREATE TABLE public.time_retained_streams (
    bucket_id uuid NOT NULL,
    stream_id uuid NOT NULL,
    bytes bigint NOT NULL
);

CREATE TABLE public.token_bucket_grants (
    token_id uuid CONSTRAINT token_grants_token_id_not_null NOT NULL,
    bucket_id uuid CONSTRAINT token_grants_bucket_id_not_null NOT NULL,
    actions text[] CONSTRAINT token_grants_actions_not_null NOT NULL,
    CONSTRAINT token_grants_actions_check CHECK ((actions <@ ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text, 'bucket.settings'::text, 'storage.inspect'::text, 'object.versions.list'::text, 'object.versions.read'::text, 'object.versions.delete'::text, 'object.versions.restore'::text]))
);

CREATE VIEW public.user_bucket_access AS
 SELECT m.user_id,
    b.id AS bucket_id,
    ARRAY( SELECT action.action
           FROM unnest(
                CASE m.role
                    WHEN 'reader'::text THEN ARRAY['bucket.list'::text, 'object.read'::text, 'storage.inspect'::text]
                    WHEN 'writer'::text THEN ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text, 'storage.inspect'::text, 'object.versions.list'::text, 'object.versions.read'::text]
                    ELSE ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text, 'bucket.settings'::text, 'storage.inspect'::text, 'object.versions.list'::text, 'object.versions.read'::text, 'object.versions.delete'::text, 'object.versions.restore'::text]
                END) action(action)
          WHERE ((m.scope = 'all'::text) OR (action.action = ANY (COALESCE(g.actions, ARRAY[]::text[]))))) AS actions
   FROM ((public.project_members m
     JOIN public.buckets b ON ((b.project_id = m.project_id)))
     LEFT JOIN public.member_bucket_grants g ON (((g.user_id = m.user_id) AND (g.bucket_id = b.id))));

CREATE TABLE public.web_users (
    id uuid DEFAULT uuidv7() NOT NULL,
    username text NOT NULL,
    password_hash text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    display_name text DEFAULT ''::text NOT NULL,
    locale text,
    theme text,
    avatar_email text DEFAULT ''::text NOT NULL,
    avatar_enabled boolean DEFAULT false NOT NULL,
    auth_revision bigint DEFAULT 0 NOT NULL,
    role text DEFAULT 'member'::text NOT NULL,
    authorization_revision bigint DEFAULT 0 NOT NULL,
    must_change_password boolean DEFAULT false NOT NULL,
    CONSTRAINT web_users_avatar_email_check CHECK ((octet_length(avatar_email) <= 320)),
    CONSTRAINT web_users_display_name_check CHECK ((octet_length(display_name) <= 240)),
    CONSTRAINT web_users_locale_check CHECK ((locale = ANY (ARRAY['en'::text, 'zh-CN'::text, 'ja'::text]))),
    CONSTRAINT web_users_role_check CHECK ((role = ANY (ARRAY['admin'::text, 'member'::text]))),
    CONSTRAINT web_users_theme_check CHECK ((theme = ANY (ARRAY['auto'::text, 'light'::text, 'dark'::text])))
);

CREATE VIEW public.token_bucket_access AS
 SELECT t.id AS token_id,
    g.bucket_id,
    ARRAY( SELECT action.action
           FROM unnest(g.actions) action(action)
          WHERE ((u.role = 'admin'::text) OR (action.action = ANY (COALESCE(a.actions, ARRAY[]::text[]))))) AS actions
   FROM (((public.api_tokens t
     JOIN public.web_users u ON ((u.id = t.user_id)))
     JOIN public.token_bucket_grants g ON ((g.token_id = t.id)))
     LEFT JOIN public.user_bucket_access a ON (((a.user_id = t.user_id) AND (a.bucket_id = g.bucket_id))));

CREATE TABLE public.token_external_grants (
    token_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    actions text[] NOT NULL,
    CONSTRAINT token_external_grants_actions_check CHECK ((actions <@ ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text]))
);

CREATE VIEW public.user_external_access AS
 SELECT m.user_id,
    b.id AS bucket_id,
    ARRAY( SELECT action.action
           FROM unnest(
                CASE m.role
                    WHEN 'reader'::text THEN ARRAY['bucket.list'::text, 'object.read'::text]
                    ELSE ARRAY['bucket.list'::text, 'object.read'::text, 'object.write'::text, 'object.delete'::text, 'object.acl'::text]
                END) action(action)
          WHERE ((m.scope = 'all'::text) OR (action.action = ANY (COALESCE(g.actions, ARRAY[]::text[]))))) AS actions
   FROM ((public.project_members m
     JOIN public.external_buckets b ON ((b.project_id = m.project_id)))
     LEFT JOIN public.member_external_grants g ON (((g.user_id = m.user_id) AND (g.bucket_id = b.id))));

CREATE VIEW public.token_external_access AS
 SELECT t.id AS token_id,
    g.bucket_id,
    ARRAY( SELECT action.action
           FROM unnest(g.actions) action(action)
          WHERE ((u.role = 'admin'::text) OR (action.action = ANY (COALESCE(a.actions, ARRAY[]::text[]))))) AS actions
   FROM (((public.api_tokens t
     JOIN public.web_users u ON ((u.id = t.user_id)))
     JOIN public.token_external_grants g ON ((g.token_id = t.id)))
     LEFT JOIN public.user_external_access a ON (((a.user_id = t.user_id) AND (a.bucket_id = g.bucket_id))));

CREATE TABLE public.transfer_changes (
    task_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    source_version uuid,
    snapshot jsonb,
    revision bigint DEFAULT 1 NOT NULL,
    reconcile boolean DEFAULT false NOT NULL,
    CONSTRAINT transfer_changes_check CHECK (((source_version IS NULL) = (snapshot IS NULL))),
    CONSTRAINT transfer_changes_object_key_check CHECK (((octet_length(object_key) >= 1) AND (octet_length(object_key) <= 1024))),
    CONSTRAINT transfer_changes_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.transfer_connections (
    task_id uuid NOT NULL,
    external_id uuid NOT NULL,
    revision bigint NOT NULL,
    encrypted bytea NOT NULL,
    CONSTRAINT transfer_connections_revision_check CHECK ((revision > 0))
);

CREATE TABLE public.transfer_external_items (
    item_id uuid NOT NULL,
    state jsonb NOT NULL
);

CREATE TABLE public.transfer_external_parts (
    item_id uuid NOT NULL,
    part_number integer NOT NULL,
    size_bytes bigint NOT NULL,
    etag text NOT NULL,
    digest bytea NOT NULL,
    CONSTRAINT transfer_external_parts_digest_check CHECK ((length(digest) = 32)),
    CONSTRAINT transfer_external_parts_part_number_check CHECK (((part_number >= 1) AND (part_number <= 10000))),
    CONSTRAINT transfer_external_parts_size_bytes_check CHECK (((size_bytes >= 0) AND (size_bytes <= '5368709120'::bigint)))
);

CREATE TABLE public.transfer_imports (
    item_id uuid NOT NULL,
    part_stream uuid,
    node_id uuid,
    operation_id uuid,
    CONSTRAINT transfer_imports_check CHECK (((node_id IS NULL) = (operation_id IS NULL)))
);

CREATE TABLE public.transfer_items (
    id uuid DEFAULT uuidv7() NOT NULL,
    task_id uuid NOT NULL,
    source_key text NOT NULL COLLATE pg_catalog."C",
    target_key text NOT NULL,
    source_version uuid,
    source_pin uuid,
    target_version uuid,
    candidate uuid,
    output_version uuid,
    snapshot jsonb NOT NULL,
    state text DEFAULT 'planning'::text NOT NULL,
    position_bytes bigint DEFAULT 0 NOT NULL,
    error text,
    reuse_target boolean DEFAULT false NOT NULL,
    confirmation jsonb,
    CONSTRAINT transfer_items_position_bytes_check CHECK ((position_bytes >= 0)),
    CONSTRAINT transfer_items_state_check CHECK ((state = ANY (ARRAY['planning'::text, 'planned'::text, 'copying'::text, 'completed'::text, 'skipped'::text, 'conflict'::text, 'cancelled'::text])))
);

CREATE TABLE public.transfer_members (
    unit_id uuid NOT NULL,
    task_id uuid NOT NULL,
    source_chunk uuid NOT NULL,
    source_offset bigint NOT NULL,
    length integer NOT NULL,
    decoded_offset bigint DEFAULT 0 NOT NULL,
    CONSTRAINT transfer_members_length_check CHECK ((length > 0)),
    CONSTRAINT transfer_members_source_offset_check CHECK ((source_offset >= 0))
);

CREATE TABLE public.transfer_parts (
    unit_id uuid NOT NULL,
    number integer NOT NULL,
    source_offset bigint NOT NULL,
    length bigint NOT NULL,
    digest bytea NOT NULL,
    etag text,
    CONSTRAINT transfer_parts_digest_check CHECK ((octet_length(digest) = 16)),
    CONSTRAINT transfer_parts_length_check CHECK ((length > 0)),
    CONSTRAINT transfer_parts_number_check CHECK (((number >= 1) AND (number <= 10000))),
    CONSTRAINT transfer_parts_source_offset_check CHECK ((source_offset >= 0))
);

CREATE TABLE public.transfer_runs (
    task_id uuid NOT NULL,
    created_by uuid,
    options jsonb NOT NULL,
    authority jsonb NOT NULL,
    storage_id uuid,
    profile_revision bigint,
    generation bigint DEFAULT 1 NOT NULL,
    phase text DEFAULT 'scan'::text NOT NULL,
    cursor_key text,
    progress jsonb NOT NULL,
    source_storage_id uuid,
    scanned boolean DEFAULT false NOT NULL,
    captured boolean DEFAULT false NOT NULL,
    sealed boolean DEFAULT false NOT NULL,
    scan_end text,
    redundancy_id uuid,
    CONSTRAINT transfer_runs_check CHECK (((redundancy_id IS NULL) OR (redundancy_id = task_id))),
    CONSTRAINT transfer_runs_generation_check CHECK ((generation > 0)),
    CONSTRAINT transfer_runs_phase_check CHECK ((phase = ANY (ARRAY['scan'::text, 'plan'::text, 'verify'::text, 'publish'::text, 'cancel'::text, 'complete'::text, 'cancelled'::text])))
);

CREATE TABLE public.transfer_sources (
    task_id uuid NOT NULL,
    source_type text NOT NULL,
    source_id uuid NOT NULL,
    generation bigint DEFAULT 0 NOT NULL,
    snapshot jsonb,
    id uuid DEFAULT uuidv7() NOT NULL,
    input jsonb,
    output jsonb,
    candidate uuid,
    state text DEFAULT 'selected'::text NOT NULL,
    scanned_bytes bigint DEFAULT 0 NOT NULL,
    written_bytes bigint DEFAULT 0 NOT NULL,
    checksum jsonb,
    upload_id text,
    source_encoding uuid,
    source_pack uuid,
    source_raw uuid,
    batch_no bigint DEFAULT 0 NOT NULL,
    CONSTRAINT transfer_sources_generation_check CHECK ((generation >= 0)),
    CONSTRAINT transfer_sources_scanned_bytes_check CHECK ((scanned_bytes >= 0)),
    CONSTRAINT transfer_sources_source_type_check CHECK ((source_type = ANY (ARRAY['raw'::text, 'chunk'::text, 'pack'::text]))),
    CONSTRAINT transfer_sources_state_check CHECK ((state = ANY (ARRAY['selected'::text, 'scanning'::text, 'copying'::text, 'verifying'::text, 'ready'::text]))),
    CONSTRAINT transfer_sources_written_bytes_check CHECK ((written_bytes >= 0))
);

CREATE TABLE public.transfer_spans (
    id uuid DEFAULT uuidv7() NOT NULL,
    unit_id uuid NOT NULL,
    source_offset bigint NOT NULL,
    length integer NOT NULL,
    hash bytea NOT NULL,
    CONSTRAINT transfer_spans_hash_check CHECK ((octet_length(hash) = 32)),
    CONSTRAINT transfer_spans_length_check CHECK ((length > 0)),
    CONSTRAINT transfer_spans_source_offset_check CHECK ((source_offset >= 0))
);

CREATE TABLE public.transfer_subscriptions (
    task_id uuid NOT NULL,
    bucket_id uuid NOT NULL,
    scope jsonb NOT NULL,
    active boolean DEFAULT true NOT NULL
);

CREATE TABLE public.upload_staging (
    upload_id uuid NOT NULL,
    storage_id uuid,
    policy_revision bigint NOT NULL,
    tail_upload text NOT NULL,
    tail_wait_seconds bigint NOT NULL,
    CONSTRAINT upload_staging_policy_revision_check CHECK ((policy_revision > 0)),
    CONSTRAINT upload_staging_tail_upload_check CHECK ((tail_upload = ANY (ARRAY['immediate'::text, 'on_demand_timeout'::text, 'on_demand'::text]))),
    CONSTRAINT upload_staging_tail_wait_seconds_check CHECK ((tail_wait_seconds > 0))
);

CREATE TABLE public.uploads (
    id uuid DEFAULT uuidv7() NOT NULL,
    bucket_id uuid NOT NULL,
    object_key text NOT NULL COLLATE pg_catalog."C",
    access_key text NOT NULL,
    state text DEFAULT 'active'::text NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    public_read boolean DEFAULT false NOT NULL,
    checksum_algorithm text,
    checksum_type text,
    manifest_hash text,
    result jsonb,
    output_stream uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    touched_at timestamp with time zone DEFAULT now() NOT NULL,
    durable_at timestamp with time zone,
    staging_storage_id uuid,
    staging_object_key text,
    completion_token uuid,
    completion_expires_at timestamp with time zone,
    raw_source_id uuid,
    remote_token uuid,
    remote_expires_at timestamp with time zone,
    remote_manifest_hash text,
    CONSTRAINT uploads_state_check CHECK ((state = ANY (ARRAY['active'::text, 'completing'::text, 'completed'::text, 'aborted'::text])))
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE public.usage_history (
    scope_id text CONSTRAINT storage_history_scope_id_not_null NOT NULL,
    snapshot_at timestamp with time zone CONSTRAINT storage_history_at_not_null NOT NULL,
    data jsonb CONSTRAINT storage_history_data_not_null NOT NULL
);

CREATE TABLE public.usage_summary (
    id text CONSTRAINT storage_insights_id_not_null NOT NULL,
    bucket_ids uuid[],
    requested_at timestamp with time zone DEFAULT now() CONSTRAINT storage_insights_requested_at_not_null NOT NULL,
    as_of timestamp with time zone,
    data jsonb,
    CONSTRAINT storage_insights_check CHECK (((id = 'global'::text) = (bucket_ids IS NULL)))
);

CREATE TABLE public.web_uploads (
    upload_id uuid NOT NULL,
    user_id uuid,
    client_id uuid NOT NULL,
    request_hash bytea NOT NULL,
    file_name text NOT NULL,
    expected_size bigint NOT NULL,
    part_size bigint NOT NULL,
    modified_at bigint,
    expected_stream_id uuid,
    CONSTRAINT web_uploads_expected_size_check CHECK (((expected_size >= 0) AND (expected_size <= '53687091200000'::bigint))),
    CONSTRAINT web_uploads_file_name_check CHECK (((octet_length(file_name) >= 1) AND (octet_length(file_name) <= 1024))),
    CONSTRAINT web_uploads_modified_at_check CHECK ((modified_at >= 0)),
    CONSTRAINT web_uploads_part_size_check CHECK (((part_size >= 5242880) AND (part_size <= '5368709120'::bigint))),
    CONSTRAINT web_uploads_request_hash_check CHECK ((octet_length(request_hash) = 32))
);

INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('cleanup', 'false', now(), now());
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('gc', 'false', now(), now());
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('pack', 'false', now(), now());
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('reclaim', 'false', now(), now());
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('repack', 'false', now(), now());
INSERT INTO "projects" ("id", "name", "description", "builtin", "allow_bucket_create", "created_at") VALUES ('00000000-0000-0000-0000-000000000001', 'Default', '', 'true', 'false', now());
INSERT INTO "quota_scopes" ("scope", "scope_id", "used_bytes", "reserved_bytes", "inflight_bytes", "object_count", "bucket_count", "logical_bytes_limit", "inflight_bytes_limit", "bucket_count_limit", "cached_bytes", "cached_compressed") VALUES ('project', '00000000-0000-0000-0000-000000000001', '0', '0', '0', '0', '0', NULL, NULL, NULL, '0', 'false');
INSERT INTO "redundancy_catalog" ("singleton") VALUES ('true');
INSERT INTO "runtime_settings" ("section", "value", "revision", "updated_at", "updated_by_user_id") VALUES ('maintenance', '{"interval": "30m", "batch_size": 1000, "max_duration": "5s", "task_retention": "30d", "audit_retention": "90d"}', '1', now(), NULL);
INSERT INTO "runtime_settings" ("section", "value", "revision", "updated_at", "updated_by_user_id") VALUES ('metrics', '{"scope_limit": 64, "query_timeout": "2m", "access_retention": "14d", "refresh_interval": "15m", "runtime_interval": "1m", "storage_interval": "15m", "runtime_retention": "24h", "storage_retention": "7d", "access_flush_interval": "1m"}', '1', now(), NULL);
INSERT INTO "runtime_settings" ("section", "value", "revision", "updated_at", "updated_by_user_id") VALUES ('requests', '{"s3_domain": null, "s3_region": "us-east-1", "s3_chunk_limit": "8MiB", "read_idle_timeout": "120s", "upload_idle_timeout": "120s"}', '1', now(), NULL);
INSERT INTO "runtime_settings" ("section", "value", "revision", "updated_at", "updated_by_user_id") VALUES ('uploads', '{"sweep_interval": "5m", "max_active_uploads": null, "client_idle_timeout": "120s", "staging_bytes_limit": null}', '2', now(), NULL);
INSERT INTO "runtime_settings" ("section", "value", "revision", "updated_at", "updated_by_user_id") VALUES ('web', '{"origin": "http://localhost:9002", "secure_cookie": true, "session_lifetime": "12h", "gravatar_base_url": "https://www.gravatar.com/avatar/"}', '1', now(), NULL);
INSERT INTO "storage_cluster_lock" ("id") VALUES ('1');
INSERT INTO "usage_summary" ("id", "bucket_ids", "requested_at", "as_of", "data") VALUES ('global', NULL, now(), NULL, NULL);

ALTER TABLE ONLY public.api_tokens
    ADD CONSTRAINT api_tokens_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.api_tokens
    ADD CONSTRAINT api_tokens_token_hash_key UNIQUE (token_hash);

ALTER TABLE ONLY public.audit_events
    ADD CONSTRAINT audit_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.bucket_change_gates
    ADD CONSTRAINT bucket_change_gates_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.bucket_mirroring
    ADD CONSTRAINT bucket_mirroring_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.bucket_tiering
    ADD CONSTRAINT bucket_tiering_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.bucket_time_windows
    ADD CONSTRAINT bucket_time_windows_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.buckets
    ADD CONSTRAINT buckets_id_project_id_key UNIQUE (id, project_id);

ALTER TABLE ONLY public.buckets
    ADD CONSTRAINT buckets_name_key UNIQUE (name);

ALTER TABLE ONLY public.buckets
    ADD CONSTRAINT buckets_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.cache_pins
    ADD CONSTRAINT cache_pins_pkey PRIMARY KEY (chunk_id, pin_type, owner_id);

ALTER TABLE ONLY public.chunk_access_stats
    ADD CONSTRAINT chunk_access_stats_pkey PRIMARY KEY (chunk_id);

ALTER TABLE ONLY public.chunk_access_windows
    ADD CONSTRAINT chunk_access_windows_pkey PRIMARY KEY (window_start, chunk_id);

ALTER TABLE ONLY public.chunk_encodings
    ADD CONSTRAINT chunk_locations_pkey PRIMARY KEY (encoding_id);

ALTER TABLE ONLY public.chunks
    ADD CONSTRAINT chunks_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.s3_credentials
    ADD CONSTRAINT credentials_pkey PRIMARY KEY (access_key_id);

ALTER TABLE ONLY public.bucket_domains
    ADD CONSTRAINT domains_pkey PRIMARY KEY (host);

ALTER TABLE ONLY public.extents
    ADD CONSTRAINT extents_pkey PRIMARY KEY (stream_id, offset_bytes);

ALTER TABLE ONLY public.external_buckets
    ADD CONSTRAINT external_buckets_id_project_id_key UNIQUE (id, project_id);

ALTER TABLE ONLY public.external_buckets
    ADD CONSTRAINT external_buckets_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.external_buckets
    ADD CONSTRAINT external_buckets_project_id_name_key UNIQUE (project_id, name);

ALTER TABLE ONLY public.external_tests
    ADD CONSTRAINT external_tests_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.fragments
    ADD CONSTRAINT fragments_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.s3_credential_grants
    ADD CONSTRAINT grants_pkey PRIMARY KEY (access_key, bucket_id);

ALTER TABLE ONLY public.image_styles
    ADD CONSTRAINT image_styles_pkey PRIMARY KEY (bucket_id, name);

ALTER TABLE ONLY public.integrity_issues
    ADD CONSTRAINT integrity_issues_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.integrity_issues
    ADD CONSTRAINT integrity_issues_task_id_subject_code_key UNIQUE (task_id, subject, code);

ALTER TABLE ONLY public.integrity_packs
    ADD CONSTRAINT integrity_packs_pkey PRIMARY KEY (task_id, pack_id);

ALTER TABLE ONLY public.journal_buckets
    ADD CONSTRAINT journal_buckets_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.journal_dictionary
    ADD CONSTRAINT journal_dictionary_pkey PRIMARY KEY (storage_id, epoch, identity_hash);

ALTER TABLE ONLY public.journal_drafts
    ADD CONSTRAINT journal_drafts_pkey PRIMARY KEY (bucket_id, seq, page);

ALTER TABLE ONLY public.journal_entries
    ADD CONSTRAINT journal_entries_pkey PRIMARY KEY (bucket_id, seq);

ALTER TABLE ONLY public.journal_file_entries
    ADD CONSTRAINT journal_file_entries_pkey PRIMARY KEY (file_id, bucket_id, seq, page, byte_offset);

ALTER TABLE ONLY public.journal_file_frames
    ADD CONSTRAINT journal_file_frames_pkey PRIMARY KEY (file_id, byte_offset);

ALTER TABLE ONLY public.journal_files
    ADD CONSTRAINT journal_files_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.journal_files
    ADD CONSTRAINT journal_files_storage_id_epoch_first_seq_key UNIQUE (storage_id, epoch, first_seq);

ALTER TABLE ONLY public.journal_holds
    ADD CONSTRAINT journal_holds_pkey PRIMARY KEY (bucket_id, seq, storage_id, unit, address);

ALTER TABLE ONLY public.journal_parts
    ADD CONSTRAINT journal_parts_pkey PRIMARY KEY (file_id, number);

ALTER TABLE ONLY public.journal_recoveries
    ADD CONSTRAINT journal_recoveries_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.journal_restore_buckets
    ADD CONSTRAINT journal_restore_buckets_pkey PRIMARY KEY (job, source_bucket);

ALTER TABLE ONLY public.journal_restore_buckets
    ADD CONSTRAINT journal_restore_buckets_target_bucket_key UNIQUE (target_bucket);

ALTER TABLE ONLY public.journal_restore_items
    ADD CONSTRAINT journal_restore_items_pkey PRIMARY KEY (job, source_bucket, object_key);

ALTER TABLE ONLY public.journal_restore_materials
    ADD CONSTRAINT journal_restore_materials_pkey PRIMARY KEY (job, identity_hash);

ALTER TABLE ONLY public.journal_restore_orphans
    ADD CONSTRAINT journal_restore_orphans_pkey PRIMARY KEY (job, address);

ALTER TABLE ONLY public.journal_restore_ranges
    ADD CONSTRAINT journal_restore_ranges_pkey PRIMARY KEY (job, source_bucket, object_key, offset_bytes);

ALTER TABLE ONLY public.journal_restore_scopes
    ADD CONSTRAINT journal_restore_scopes_pkey PRIMARY KEY (storage_id, job);

ALTER TABLE ONLY public.journal_snapshot_buckets
    ADD CONSTRAINT journal_snapshot_buckets_pkey PRIMARY KEY (snapshot_id, bucket_id);

ALTER TABLE ONLY public.journal_snapshot_current
    ADD CONSTRAINT journal_snapshot_current_pkey PRIMARY KEY (storage_id, bucket_id, object_key);

ALTER TABLE ONLY public.journal_snapshot_gc
    ADD CONSTRAINT journal_snapshot_gc_pkey PRIMARY KEY (storage_id, object_id, kind, page_no);

ALTER TABLE ONLY public.journal_snapshot_holds
    ADD CONSTRAINT journal_snapshot_holds_pkey PRIMARY KEY (bucket_id, seq, storage_id, unit, address);

ALTER TABLE ONLY public.journal_snapshot_inputs
    ADD CONSTRAINT journal_snapshot_inputs_pkey PRIMARY KEY (bucket_id, seq, page);

ALTER TABLE ONLY public.journal_snapshot_members
    ADD CONSTRAINT journal_snapshot_members_pkey PRIMARY KEY (owner, family, bucket_id, seq);

ALTER TABLE ONLY public.journal_snapshot_pages
    ADD CONSTRAINT journal_snapshot_pages_pkey PRIMARY KEY (owner, page_no);

ALTER TABLE ONLY public.journal_snapshot_refs
    ADD CONSTRAINT journal_snapshot_refs_pkey PRIMARY KEY (snapshot_id, position_no);

ALTER TABLE ONLY public.journal_snapshot_refs
    ADD CONSTRAINT journal_snapshot_refs_snapshot_id_owner_page_no_key UNIQUE (snapshot_id, owner, page_no);

ALTER TABLE ONLY public.journal_snapshot_usage
    ADD CONSTRAINT journal_snapshot_usage_pkey PRIMARY KEY (storage_id, bucket_id);

ALTER TABLE ONLY public.journal_snapshot_work
    ADD CONSTRAINT journal_snapshot_work_pkey PRIMARY KEY (snapshot_id, bucket_id, object_key);

ALTER TABLE ONLY public.journal_snapshots
    ADD CONSTRAINT journal_snapshots_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.journal_snapshots
    ADD CONSTRAINT journal_snapshots_storage_id_id_key UNIQUE (storage_id, id);

ALTER TABLE ONLY public.journal_stores
    ADD CONSTRAINT journal_stores_pkey PRIMARY KEY (storage_id);

ALTER TABLE ONLY public.key_fingerprints
    ADD CONSTRAINT key_fingerprints_pkey PRIMARY KEY (key_id);

ALTER TABLE ONLY public.key_replacements
    ADD CONSTRAINT key_replacements_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.maintenance_controls
    ADD CONSTRAINT maintenance_controls_pkey PRIMARY KEY (policy);

ALTER TABLE ONLY public.maintenance_previews
    ADD CONSTRAINT maintenance_previews_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.setup_tokens
    ADD CONSTRAINT manage_setup_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY public.managed_keys
    ADD CONSTRAINT managed_keys_name_key UNIQUE (name);

ALTER TABLE ONLY public.managed_keys
    ADD CONSTRAINT managed_keys_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.media_operations
    ADD CONSTRAINT media_operations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.media_operations
    ADD CONSTRAINT media_operations_user_id_token_id_client_id_key UNIQUE NULLS NOT DISTINCT (user_id, token_id, client_id);

ALTER TABLE ONLY public.member_external_grants
    ADD CONSTRAINT member_external_grants_pkey PRIMARY KEY (user_id, bucket_id);

ALTER TABLE ONLY public.member_bucket_grants
    ADD CONSTRAINT member_grants_pkey PRIMARY KEY (user_id, bucket_id);

ALTER TABLE ONLY public.mirroring_keys
    ADD CONSTRAINT mirroring_keys_pkey PRIMARY KEY (bucket_id, object_key);

ALTER TABLE ONLY public.mokyu_meta
    ADD CONSTRAINT mokyu_meta_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY public.multipart_carriers
    ADD CONSTRAINT multipart_carriers_pkey PRIMARY KEY (location_id);

ALTER TABLE ONLY public.multipart_carriers
    ADD CONSTRAINT multipart_carriers_upload_id_stream_id_key UNIQUE (upload_id, stream_id);

ALTER TABLE ONLY public.multipart_files
    ADD CONSTRAINT multipart_files_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.multipart_files
    ADD CONSTRAINT multipart_files_source_id_key UNIQUE (source_id);

ALTER TABLE ONLY public.multipart_tails
    ADD CONSTRAINT multipart_tails_object_key_key UNIQUE (object_key);

ALTER TABLE ONLY public.multipart_tails
    ADD CONSTRAINT multipart_tails_pkey PRIMARY KEY (fragment_id);

ALTER TABLE ONLY public.node_access
    ADD CONSTRAINT node_access_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.node_boots
    ADD CONSTRAINT node_boots_pkey PRIMARY KEY (node_id, boot_id);

ALTER TABLE ONLY public.node_completion_parts
    ADD CONSTRAINT node_completion_parts_pkey PRIMARY KEY (upload_id, ordinal);

ALTER TABLE ONLY public.node_completion_parts
    ADD CONSTRAINT node_completion_parts_upload_id_part_number_key UNIQUE (upload_id, part_number);

ALTER TABLE ONLY public.node_completions
    ADD CONSTRAINT node_completions_pkey PRIMARY KEY (upload_id);

ALTER TABLE ONLY public.node_handoffs
    ADD CONSTRAINT node_handoffs_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.node_key_rotations
    ADD CONSTRAINT node_key_rotations_operation_id_key UNIQUE (operation_id);

ALTER TABLE ONLY public.node_key_rotations
    ADD CONSTRAINT node_key_rotations_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.node_multipart_operations
    ADD CONSTRAINT node_multipart_operations_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_native_work
    ADD CONSTRAINT node_native_work_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_native_work
    ADD CONSTRAINT node_native_work_token_key UNIQUE (token);

ALTER TABLE ONLY public.node_notices
    ADD CONSTRAINT node_notices_event_id_key UNIQUE (event_id);

ALTER TABLE ONLY public.node_notices
    ADD CONSTRAINT node_notices_pkey PRIMARY KEY (node_id, slot);

ALTER TABLE ONLY public.node_object_changes
    ADD CONSTRAINT node_object_changes_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_read_permits
    ADD CONSTRAINT node_read_permits_pkey PRIMARY KEY (token, read_id);

ALTER TABLE ONLY public.node_read_sources
    ADD CONSTRAINT node_read_sources_pkey PRIMARY KEY (window_id, kind, location_id);

ALTER TABLE ONLY public.node_read_windows
    ADD CONSTRAINT node_read_windows_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.node_read_windows
    ADD CONSTRAINT node_read_windows_read_id_offset_bytes_key UNIQUE (read_id, offset_bytes);

ALTER TABLE ONLY public.node_reads
    ADD CONSTRAINT node_reads_node_id_fence_operation_id_key UNIQUE (node_id, fence, operation_id);

ALTER TABLE ONLY public.node_reads
    ADD CONSTRAINT node_reads_pkey PRIMARY KEY (read_id);

ALTER TABLE ONLY public.node_reports
    ADD CONSTRAINT node_reports_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.node_runtime_samples
    ADD CONSTRAINT node_runtime_samples_pkey PRIMARY KEY (node_id, boot_id, sequence);

ALTER TABLE ONLY public.node_sessions
    ADD CONSTRAINT node_sessions_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.node_work
    ADD CONSTRAINT node_work_maintenance_token_key UNIQUE (maintenance_token);

ALTER TABLE ONLY public.node_work
    ADD CONSTRAINT node_work_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_work
    ADD CONSTRAINT node_work_token_key UNIQUE (token);

ALTER TABLE ONLY public.node_write_batches
    ADD CONSTRAINT node_write_batches_pkey PRIMARY KEY (node_id, operation_id, batch_id);

ALTER TABLE ONLY public.node_write_local
    ADD CONSTRAINT node_write_local_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_write_permits
    ADD CONSTRAINT node_write_permits_pkey PRIMARY KEY (token);

ALTER TABLE ONLY public.node_write_raw
    ADD CONSTRAINT node_write_raw_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_write_tails
    ADD CONSTRAINT node_write_tails_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_lease_id_key UNIQUE (lease_id);

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_pkey PRIMARY KEY (node_id, operation_id);

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_stream_id_key UNIQUE (stream_id);

ALTER TABLE ONLY public.nodes
    ADD CONSTRAINT nodes_name_key UNIQUE (name);

ALTER TABLE ONLY public.nodes
    ADD CONSTRAINT nodes_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.nonce_counters
    ADD CONSTRAINT nonce_counters_pkey PRIMARY KEY (block_key_id, type_tag);

ALTER TABLE ONLY public.nonce_observations
    ADD CONSTRAINT nonce_observations_pkey PRIMARY KEY (block_key_id);

ALTER TABLE ONLY public.notification_consumers
    ADD CONSTRAINT notification_consumers_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.notification_targets
    ADD CONSTRAINT notification_targets_pkey PRIMARY KEY (notification_id, node_id, generation);

ALTER TABLE ONLY public.notifications
    ADD CONSTRAINT notifications_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.notifications
    ADD CONSTRAINT notifications_transaction_id_scope_resource_id_object_key_key UNIQUE (transaction_id, scope, resource_id, object_key);

ALTER TABLE ONLY public.object_time_points
    ADD CONSTRAINT object_time_points_pkey PRIMARY KEY (bucket_id, object_key, seq);

ALTER TABLE ONLY public.object_version_clocks
    ADD CONSTRAINT object_version_clocks_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.object_versions
    ADD CONSTRAINT object_versions_bucket_id_object_key_version_id_key UNIQUE (bucket_id, object_key, version_id);

ALTER TABLE ONLY public.object_versions
    ADD CONSTRAINT object_versions_pkey PRIMARY KEY (bucket_id, object_key, seq);

ALTER TABLE ONLY public.object_write_receipts
    ADD CONSTRAINT object_write_receipts_pkey PRIMARY KEY (stream_id);

ALTER TABLE ONLY public.objects
    ADD CONSTRAINT objects_pkey PRIMARY KEY (bucket_id, object_key);

ALTER TABLE ONLY public.objects
    ADD CONSTRAINT objects_stream_id_key UNIQUE (stream_id);

ALTER TABLE ONLY public.pack_access_windows
    ADD CONSTRAINT pack_access_windows_pkey PRIMARY KEY (window_start, pack_id);

ALTER TABLE ONLY public.pack_changes
    ADD CONSTRAINT pack_changes_pkey PRIMARY KEY (pack_id);

ALTER TABLE ONLY public.pack_inputs
    ADD CONSTRAINT pack_inputs_pkey PRIMARY KEY (task_id, chunk_id);

ALTER TABLE ONLY public.pack_maintenance
    ADD CONSTRAINT pack_maintenance_pkey PRIMARY KEY (stream_id);

ALTER TABLE ONLY public.pack_member_access_windows
    ADD CONSTRAINT pack_member_access_windows_pkey PRIMARY KEY (window_start, pack_id, chunk_id);

ALTER TABLE ONLY public.pack_members
    ADD CONSTRAINT pack_members_pack_id_chunk_id_key UNIQUE (pack_id, chunk_id);

ALTER TABLE ONLY public.pack_members
    ADD CONSTRAINT pack_members_pkey PRIMARY KEY (pack_id, ordinal);

ALTER TABLE ONLY public.pack_read_shapes
    ADD CONSTRAINT pack_read_shapes_pkey PRIMARY KEY (stream_id, start_bytes, end_bytes, observed_hour);

ALTER TABLE ONLY public.pack_repack_queue
    ADD CONSTRAINT pack_repack_queue_pkey PRIMARY KEY (task_id, stream_id);

ALTER TABLE ONLY public.packs
    ADD CONSTRAINT packs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.parts
    ADD CONSTRAINT parts_pkey PRIMARY KEY (upload_id, part_number);

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_pkey PRIMARY KEY (chunk_id);

ALTER TABLE ONLY public.physical_demand
    ADD CONSTRAINT physical_demand_pkey PRIMARY KEY (unit, physical_id);

ALTER TABLE ONLY public.physical_demand_windows
    ADD CONSTRAINT physical_demand_windows_pkey PRIMARY KEY (unit, physical_id, hour_start);

ALTER TABLE ONLY public.project_members
    ADD CONSTRAINT project_members_pkey PRIMARY KEY (user_id, project_id);

ALTER TABLE ONLY public.projects
    ADD CONSTRAINT projects_name_key UNIQUE (name);

ALTER TABLE ONLY public.projects
    ADD CONSTRAINT projects_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.quota_scopes
    ADD CONSTRAINT quota_accounts_pkey PRIMARY KEY (scope, scope_id);

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_output_stream_key UNIQUE (result_stream_id);

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_stream_id_key UNIQUE (stream_id);

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_upload_id_key UNIQUE (upload_id);

ALTER TABLE ONLY public.quota_writes
    ADD CONSTRAINT quota_writes_pkey PRIMARY KEY (stream_id);

ALTER TABLE ONLY public.raw_page_groups
    ADD CONSTRAINT raw_page_groups_pkey PRIMARY KEY (source_id, group_no);

ALTER TABLE ONLY public.raw_processing
    ADD CONSTRAINT raw_processing_pkey PRIMARY KEY (stream_id);

ALTER TABLE ONLY public.raw_ranges
    ADD CONSTRAINT raw_ranges_pkey PRIMARY KEY (stream_id, offset_bytes);

ALTER TABLE ONLY public.raw_sources
    ADD CONSTRAINT raw_sources_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.raw_uploads
    ADD CONSTRAINT raw_uploads_pkey PRIMARY KEY (source_id);

ALTER TABLE ONLY public.redundancy_backlogs
    ADD CONSTRAINT redundancy_backlogs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.redundancy_catalog
    ADD CONSTRAINT redundancy_catalog_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY public.redundancy_links
    ADD CONSTRAINT redundancy_links_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.replica_publications
    ADD CONSTRAINT replica_publications_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.replica_targets
    ADD CONSTRAINT replica_targets_pkey PRIMARY KEY (publication_id, link_id);

ALTER TABLE ONLY public.runtime_samples
    ADD CONSTRAINT runtime_history_pkey PRIMARY KEY (sampled_at);

ALTER TABLE ONLY public.runtime_settings
    ADD CONSTRAINT runtime_settings_pkey PRIMARY KEY (section);

ALTER TABLE ONLY public.session_refresh_tokens
    ADD CONSTRAINT session_refresh_tokens_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.session_refresh_tokens
    ADD CONSTRAINT session_refresh_tokens_token_hash_key UNIQUE (token_hash);

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_id_key UNIQUE (id);

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_pkey PRIMARY KEY (token_hash);

ALTER TABLE ONLY public.staging_objects
    ADD CONSTRAINT staging_objects_pkey PRIMARY KEY (storage_id, object_key);

ALTER TABLE ONLY public.storage_backup_discards
    ADD CONSTRAINT storage_backup_discards_pkey PRIMARY KEY (media_id, fragment_id);

ALTER TABLE ONLY public.storage_backups
    ADD CONSTRAINT storage_backup_domain UNIQUE (operation, storage_group);

ALTER TABLE ONLY public.storage_backup_files
    ADD CONSTRAINT storage_backup_files_pkey PRIMARY KEY (backup_id, sequence, shard);

ALTER TABLE ONLY public.storage_backup_moves
    ADD CONSTRAINT storage_backup_moves_pkey PRIMARY KEY (job_id, backup_id, sequence, shard);

ALTER TABLE ONLY public.storage_backups
    ADD CONSTRAINT storage_backup_ordinal UNIQUE (operation, ordinal);

ALTER TABLE ONLY public.storage_backup_scans
    ADD CONSTRAINT storage_backup_scans_pkey PRIMARY KEY (cluster_id);

ALTER TABLE ONLY public.storage_backups
    ADD CONSTRAINT storage_backups_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_cluster_history
    ADD CONSTRAINT storage_cluster_history_pkey PRIMARY KEY (cluster_id, revision);

ALTER TABLE ONLY public.storage_cluster_lock
    ADD CONSTRAINT storage_cluster_lock_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_cluster_runs
    ADD CONSTRAINT storage_cluster_runs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_clusters
    ADD CONSTRAINT storage_clusters_name_key UNIQUE (name);

ALTER TABLE ONLY public.storage_clusters
    ADD CONSTRAINT storage_clusters_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_devices
    ADD CONSTRAINT storage_devices_node_id_key UNIQUE (node_id);

ALTER TABLE ONLY public.storage_devices
    ADD CONSTRAINT storage_devices_pkey PRIMARY KEY (media_id);

ALTER TABLE ONLY public.storage_fragments
    ADD CONSTRAINT storage_fragment_slot UNIQUE (operation, sequence, copy_index, shard_index);

ALTER TABLE ONLY public.storage_fragments
    ADD CONSTRAINT storage_fragments_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.usage_history
    ADD CONSTRAINT storage_history_pkey PRIMARY KEY (scope_id, snapshot_at);

ALTER TABLE ONLY public.usage_summary
    ADD CONSTRAINT storage_insights_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_journal_publications
    ADD CONSTRAINT storage_journal_publication_revision UNIQUE (namespace_id, revision);

ALTER TABLE ONLY public.storage_journal_publications
    ADD CONSTRAINT storage_journal_publications_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_journal_receipts
    ADD CONSTRAINT storage_journal_receipts_pkey PRIMARY KEY (namespace_id, media_id);

ALTER TABLE ONLY public.storage_journal_sources
    ADD CONSTRAINT storage_journal_sources_pkey PRIMARY KEY (operation);

ALTER TABLE ONLY public.storage_maintenance
    ADD CONSTRAINT storage_maintenance_pkey PRIMARY KEY (storage_id, policy);

ALTER TABLE ONLY public.storage_member_moves
    ADD CONSTRAINT storage_member_moves_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_object_writes
    ADD CONSTRAINT storage_object_writes_pkey PRIMARY KEY (operation);

ALTER TABLE ONLY public.storage_objects
    ADD CONSTRAINT storage_objects_namespace_id_path_hash_key UNIQUE (namespace_id, path_hash);

ALTER TABLE ONLY public.storage_objects
    ADD CONSTRAINT storage_objects_pkey PRIMARY KEY (namespace_id, payload_id);

ALTER TABLE ONLY public.storage_payloads
    ADD CONSTRAINT storage_payload_identity UNIQUE (namespace_id, payload_id, revision);

ALTER TABLE ONLY public.storage_payloads
    ADD CONSTRAINT storage_payloads_pkey PRIMARY KEY (operation);

ALTER TABLE ONLY public.storage_profiles
    ADD CONSTRAINT storage_profiles_pkey PRIMARY KEY (storage_id);

ALTER TABLE ONLY public.storage_rate_state
    ADD CONSTRAINT storage_rate_state_pkey PRIMARY KEY (storage_id, metric);

ALTER TABLE ONLY public.storage_recovery_catalogs
    ADD CONSTRAINT storage_recovery_catalogs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_recovery_cursors
    ADD CONSTRAINT storage_recovery_cursor_id PRIMARY KEY (catalog, media, scope);

ALTER TABLE ONLY public.storage_recovery_entries
    ADD CONSTRAINT storage_recovery_entry_id PRIMARY KEY (catalog, category, id, "position");

ALTER TABLE ONLY public.storage_recovery_files
    ADD CONSTRAINT storage_recovery_file_id PRIMARY KEY (catalog, operation);

ALTER TABLE ONLY public.storage_recovery_objects
    ADD CONSTRAINT storage_recovery_objects_pkey PRIMARY KEY (catalog, path_hash);

ALTER TABLE ONLY public.storage_recovery_shards
    ADD CONSTRAINT storage_recovery_shards_pkey PRIMARY KEY (catalog, operation, sequence, shard_index, copy_index);

ALTER TABLE ONLY public.storage_repairs
    ADD CONSTRAINT storage_repairs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.storage_reservations
    ADD CONSTRAINT storage_reservations_pkey PRIMARY KEY (operation, media_id);

ALTER TABLE ONLY public.storage_run_snapshots
    ADD CONSTRAINT storage_run_snapshots_pkey PRIMARY KEY (run_id, storage_id);

ALTER TABLE ONLY public.storages
    ADD CONSTRAINT storage_targets_name_key UNIQUE (name);

ALTER TABLE ONLY public.storage_permits
    ADD CONSTRAINT store_permits_pkey PRIMARY KEY (token);

ALTER TABLE ONLY public.storages
    ADD CONSTRAINT stores_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.stream_leases
    ADD CONSTRAINT stream_leases_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.streams
    ADD CONSTRAINT streams_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.tier_locations
    ADD CONSTRAINT tier_locations_address_key UNIQUE (address);

ALTER TABLE ONLY public.tier_locations
    ADD CONSTRAINT tier_locations_pkey PRIMARY KEY (unit, physical_id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_target_address_key UNIQUE (target_address);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_unit_physical_id_key UNIQUE (unit, physical_id);

ALTER TABLE ONLY public.tier_scans
    ADD CONSTRAINT tier_scans_pkey PRIMARY KEY (bucket_id);

ALTER TABLE ONLY public.time_restore_items
    ADD CONSTRAINT time_restore_items_pkey PRIMARY KEY (plan_id, object_key);

ALTER TABLE ONLY public.time_restore_plans
    ADD CONSTRAINT time_restore_plans_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.time_retained_streams
    ADD CONSTRAINT time_retained_streams_pkey PRIMARY KEY (bucket_id, stream_id);

ALTER TABLE ONLY public.token_external_grants
    ADD CONSTRAINT token_external_grants_pkey PRIMARY KEY (token_id, bucket_id);

ALTER TABLE ONLY public.token_bucket_grants
    ADD CONSTRAINT token_grants_pkey PRIMARY KEY (token_id, bucket_id);

ALTER TABLE ONLY public.transfer_changes
    ADD CONSTRAINT transfer_changes_pkey PRIMARY KEY (task_id, object_key);

ALTER TABLE ONLY public.transfer_connections
    ADD CONSTRAINT transfer_connections_pkey PRIMARY KEY (task_id, external_id);

ALTER TABLE ONLY public.transfer_external_items
    ADD CONSTRAINT transfer_external_items_pkey PRIMARY KEY (item_id);

ALTER TABLE ONLY public.transfer_external_parts
    ADD CONSTRAINT transfer_external_parts_pkey PRIMARY KEY (item_id, part_number);

ALTER TABLE ONLY public.transfer_imports
    ADD CONSTRAINT transfer_imports_pkey PRIMARY KEY (item_id);

ALTER TABLE ONLY public.transfer_items
    ADD CONSTRAINT transfer_items_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.transfer_members
    ADD CONSTRAINT transfer_members_pkey PRIMARY KEY (task_id, source_chunk);

ALTER TABLE ONLY public.transfer_members
    ADD CONSTRAINT transfer_members_unit_id_source_offset_key UNIQUE (unit_id, source_offset);

ALTER TABLE ONLY public.transfer_parts
    ADD CONSTRAINT transfer_parts_pkey PRIMARY KEY (unit_id, number);

ALTER TABLE ONLY public.transfer_runs
    ADD CONSTRAINT transfer_runs_pkey PRIMARY KEY (task_id);

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_id_key UNIQUE (id);

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_pkey PRIMARY KEY (task_id, source_type, source_id, batch_no);

ALTER TABLE ONLY public.transfer_spans
    ADD CONSTRAINT transfer_spans_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.transfer_spans
    ADD CONSTRAINT transfer_spans_unit_id_source_offset_key UNIQUE (unit_id, source_offset);

ALTER TABLE ONLY public.transfer_subscriptions
    ADD CONSTRAINT transfer_subscriptions_pkey PRIMARY KEY (task_id);

ALTER TABLE ONLY public.upload_staging
    ADD CONSTRAINT upload_staging_pkey PRIMARY KEY (upload_id);

ALTER TABLE ONLY public.uploads
    ADD CONSTRAINT uploads_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.web_uploads
    ADD CONSTRAINT web_uploads_pkey PRIMARY KEY (upload_id);

ALTER TABLE ONLY public.web_uploads
    ADD CONSTRAINT web_uploads_user_id_client_id_key UNIQUE (user_id, client_id);

ALTER TABLE ONLY public.web_users
    ADD CONSTRAINT web_users_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.web_users
    ADD CONSTRAINT web_users_username_key UNIQUE (username);

CREATE INDEX api_tokens_user ON public.api_tokens USING btree (user_id, id);

CREATE INDEX audit_events_actor ON public.audit_events USING btree (actor_id, id);

CREATE INDEX audit_events_bucket ON public.audit_events USING btree (bucket_id, id);

CREATE INDEX audit_events_created ON public.audit_events USING btree (created_at, id);

CREATE INDEX audit_events_project ON public.audit_events USING btree (project_id, id);

CREATE INDEX audit_events_request ON public.audit_events USING btree (request_id) WHERE (request_id IS NOT NULL);

CREATE INDEX bucket_tiering_cold ON public.bucket_tiering USING btree (cold_storage, bucket_id);

CREATE INDEX bucket_tiering_hot ON public.bucket_tiering USING btree (hot_storage, bucket_id);

CREATE INDEX buckets_project ON public.buckets USING btree (project_id, name);

CREATE INDEX buckets_store ON public.buckets USING btree (storage_id);

CREATE INDEX chunk_access_history ON public.chunk_access_windows USING btree (chunk_id, window_start);

CREATE UNIQUE INDEX chunk_encodings_current ON public.chunk_encodings USING btree (chunk_id) WHERE (state = 'ready'::text);

CREATE INDEX chunk_encodings_gc ON public.chunk_encodings USING btree (unreferenced_at, encoding_id) WHERE (state = ANY (ARRAY['retired'::text, 'deleting'::text]));

CREATE INDEX chunk_encodings_uploading_owner ON public.chunk_encodings USING btree (owner_task) WHERE ((owner_task IS NOT NULL) AND (state = 'uploading'::text));

CREATE INDEX chunk_locations_store ON public.chunk_encodings USING btree (storage_id) WHERE (storage_id IS NOT NULL);

CREATE UNIQUE INDEX chunks_dedup ON public.chunks USING btree (storage_id, hash, raw_size) WHERE (state = ANY (ARRAY['preparing'::text, 'uploading'::text, 'ready'::text]));

CREATE INDEX chunks_deleted ON public.chunks USING btree (deleted_at, id) WHERE (state = 'deleted'::text);

CREATE INDEX chunks_gc ON public.chunks USING btree (unreferenced_at, id) WHERE (state = ANY (ARRAY['ready'::text, 'failed'::text, 'deleting'::text]));

CREATE INDEX chunks_owner ON public.chunks USING btree (owner_stream) WHERE (owner_stream IS NOT NULL);

CREATE INDEX chunks_pack ON public.chunks USING btree (pack_id) WHERE (pack_id IS NOT NULL);

CREATE INDEX chunks_pending_key ON public.chunks USING btree (block_key_id) WHERE (state = ANY (ARRAY['preparing'::text, 'uploading'::text]));

CREATE INDEX chunks_range_repack ON public.chunks USING btree (repack_after, id) WHERE (range_split_at IS NOT NULL);

CREATE INDEX chunks_store ON public.chunks USING btree (storage_id) WHERE (storage_id IS NOT NULL);

CREATE INDEX credentials_project ON public.s3_credentials USING btree (project_id);

CREATE INDEX encodings_owner_stream ON public.chunk_encodings USING btree (owner_stream) WHERE (owner_stream IS NOT NULL);

CREATE INDEX encodings_quarantined ON public.chunk_encodings USING btree (storage_id, encoding_id) WHERE (quarantined_at IS NOT NULL);

CREATE INDEX encodings_recovery ON public.chunk_encodings USING btree (storage_id, unreferenced_at, encoding_id) WHERE recovery_pending;

CREATE INDEX encodings_sync ON public.chunk_encodings USING btree (chunk_id) WHERE (sync_pending AND (state = ANY (ARRAY['ready'::text, 'uploading'::text])) AND (quarantined_at IS NULL));

CREATE INDEX extents_chunk ON public.extents USING btree (chunk_id) WHERE (chunk_id IS NOT NULL);

CREATE INDEX extents_fragment ON public.extents USING btree (fragment_id) WHERE (fragment_id IS NOT NULL);

CREATE INDEX external_tests_bucket ON public.external_tests USING btree (external_id, created_at DESC, id DESC);

CREATE INDEX fragments_cleanup ON public.fragments USING btree (created_at, id);

CREATE INDEX fragments_file ON public.fragments USING btree (file_id, file_offset) WHERE (file_id IS NOT NULL);

CREATE INDEX fragments_owner ON public.fragments USING btree (owner_stream) WHERE (owner_stream IS NOT NULL);

CREATE INDEX integrity_issues_page ON public.integrity_issues USING btree (task_id, id);

CREATE INDEX journal_buckets_scan ON public.journal_buckets USING btree (scanning, bucket_id);

CREATE INDEX journal_buckets_storage ON public.journal_buckets USING btree (storage_id, bucket_id);

CREATE INDEX journal_complete_draft ON public.journal_drafts USING btree (bucket_id, seq, final_page);

CREATE INDEX journal_draft_queue ON public.journal_drafts USING btree (assigned, bucket_id, seq, page);

CREATE INDEX journal_entries_stream ON public.journal_entries USING btree (stream_id);

CREATE INDEX journal_file_entry ON public.journal_file_entries USING btree (bucket_id, seq);

CREATE INDEX journal_files_state ON public.journal_files USING btree (storage_id, state, first_seq);

CREATE INDEX journal_held_address ON public.journal_holds USING btree (storage_id, unit, address);

CREATE INDEX journal_held_identity ON public.journal_holds USING btree (address, unit);

CREATE INDEX journal_held_key ON public.journal_holds USING btree (block_key);

CREATE INDEX journal_recoveries_source ON public.journal_recoveries USING btree (source_storage, state);

CREATE INDEX journal_recoveries_work ON public.journal_recoveries USING btree (state, created_at);

CREATE INDEX journal_restore_addresses ON public.journal_restore_materials USING btree (address);

CREATE INDEX journal_snapshot_family ON public.journal_snapshot_pages USING btree (owner, family);

CREATE INDEX journal_snapshot_gc_due ON public.journal_snapshot_gc USING btree (storage_id, reclaim_at);

CREATE INDEX journal_snapshot_hold_address ON public.journal_snapshot_holds USING btree (address, unit);

CREATE INDEX journal_snapshot_member_key ON public.journal_snapshot_members USING btree (bucket_id, object_key, seq);

CREATE INDEX journal_snapshot_queue ON public.journal_snapshots USING btree (storage_id, state, planned_at);

CREATE INDEX journal_snapshot_ref_owner ON public.journal_snapshot_refs USING btree (owner, page_no);

CREATE INDEX key_replacements_expiry ON public.key_replacements USING btree (expires_at);

CREATE INDEX maintenance_previews_expiry ON public.maintenance_previews USING btree (expires_at);

CREATE UNIQUE INDEX managed_keys_fingerprint ON public.managed_keys USING btree (fingerprint);

CREATE INDEX media_operations_cleanup ON public.media_operations USING btree (created_at, id);

CREATE INDEX member_bucket_grants_bucket ON public.member_bucket_grants USING btree (bucket_id, user_id);

CREATE INDEX member_external_bucket ON public.member_external_grants USING btree (bucket_id);

CREATE INDEX member_external_membership ON public.member_external_grants USING btree (user_id, project_id);

CREATE UNIQUE INDEX mirroring_keys_task_idx ON public.mirroring_keys USING btree (task_id);

CREATE INDEX multipart_carriers_storage ON public.multipart_carriers USING btree (storage_id, created_at);

CREATE INDEX multipart_carriers_stream ON public.multipart_carriers USING btree (stream_id);

CREATE INDEX multipart_files_node ON public.multipart_files USING btree (node_id, id);

CREATE INDEX multipart_files_reclaim ON public.multipart_files USING btree (storage_id, id) WHERE reclaim_pending;

CREATE INDEX multipart_files_upload ON public.multipart_files USING btree (upload_id, state);

CREATE INDEX multipart_tails_owner ON public.multipart_tails USING btree (node_id, requested, retry_at, created_at);

CREATE INDEX multipart_tails_upload ON public.multipart_tails USING btree (upload_id);

CREATE INDEX node_multipart_operations_expiry ON public.node_multipart_operations USING btree (node_id, created_at);

CREATE INDEX node_native_work_expiry ON public.node_native_work USING btree (expires_at) WHERE (result_hash IS NULL);

CREATE INDEX node_object_changes_expiry ON public.node_object_changes USING btree (node_id, created_at);

CREATE INDEX node_read_permits_read ON public.node_read_permits USING btree (read_id);

CREATE INDEX node_read_sources_location ON public.node_read_sources USING btree (kind, location_id);

CREATE INDEX node_runtime_expire ON public.node_runtime_samples USING btree (received_at);

CREATE INDEX node_runtime_time ON public.node_runtime_samples USING btree (node_id, received_at DESC);

CREATE INDEX node_work_expiry ON public.node_work USING btree (expires_at) WHERE (result_hash IS NULL);

CREATE INDEX node_work_task ON public.node_work USING btree (task_id);

CREATE INDEX node_write_batches_pending ON public.node_write_batches USING btree (node_id, operation_id) WHERE (commit_hash IS NULL);

CREATE INDEX node_write_permits_batch ON public.node_write_permits USING btree (node_id, operation_id, batch_id);

CREATE INDEX node_writes_cleanup ON public.node_writes USING btree (node_id, created_at);

CREATE INDEX node_writes_key ON public.node_writes USING btree (block_key_id) WHERE ((state = 'active'::text) AND (block_key_id IS NOT NULL));

CREATE INDEX nodes_data_region ON public.nodes USING btree (data_region);

CREATE INDEX nodes_role_enabled ON public.nodes USING btree (role, enabled);

CREATE INDEX notification_targets_pending ON public.notification_targets USING btree (node_id, generation, notification_id) WHERE ((applied_at IS NULL) AND (retired_at IS NULL));

CREATE INDEX notifications_created ON public.notifications USING btree (created_at, id);

CREATE INDEX object_versions_stream ON public.object_versions USING btree (stream_id);

CREATE INDEX objects_catalog_category ON public.objects USING btree (bucket_id, catalog_category, object_key) WHERE (stream_id IS NOT NULL);

CREATE INDEX objects_catalog_modified ON public.objects USING btree (bucket_id, catalog_modified, object_key) WHERE (stream_id IS NOT NULL);

CREATE INDEX objects_catalog_search ON public.objects USING gin (object_key COLLATE "default" public.gin_trgm_ops) WHERE (stream_id IS NOT NULL);

CREATE INDEX objects_catalog_size ON public.objects USING btree (bucket_id, catalog_size, object_key) WHERE (stream_id IS NOT NULL);

CREATE INDEX objects_empty ON public.objects USING btree (bucket_id, object_key) WHERE (stream_id IS NULL);

CREATE INDEX pack_access_history ON public.pack_access_windows USING btree (pack_id, window_start);

CREATE INDEX pack_changes_due ON public.pack_changes USING btree (reason, next_check_at, pack_id);

CREATE UNIQUE INDEX pack_inputs_chunk ON public.pack_inputs USING btree (chunk_id);

CREATE INDEX pack_maintenance_due ON public.pack_maintenance USING btree (next_check_at, stream_id);

CREATE INDEX pack_member_access_lookup ON public.pack_member_access_windows USING btree (pack_id, window_start);

CREATE INDEX pack_members_chunk ON public.pack_members USING btree (chunk_id);

CREATE INDEX pack_members_key ON public.pack_members USING btree (block_key_id) WHERE (block_key_id IS NOT NULL);

CREATE INDEX pack_repack_priority ON public.pack_repack_queue USING btree (task_id, saved_gets DESC, stream_id);

CREATE INDEX pack_shapes_expiry ON public.pack_read_shapes USING btree (observed_hour);

CREATE INDEX packs_gc ON public.packs USING btree (unreferenced_at, id) WHERE (state = ANY (ARRAY['retired'::text, 'deleting'::text]));

CREATE INDEX packs_preparing_owner ON public.packs USING btree (owner_task) WHERE ((owner_task IS NOT NULL) AND (state = 'preparing'::text));

CREATE INDEX packs_quarantined ON public.packs USING btree (storage_id, id) WHERE (quarantined_at IS NOT NULL);

CREATE INDEX packs_store ON public.packs USING btree (storage_id) WHERE (storage_id IS NOT NULL);

CREATE INDEX parts_remote_pending ON public.parts USING btree (remote_node_id, remote_retry_at) WHERE ((remote_node_id IS NOT NULL) AND (remote_etag IS NULL));

CREATE INDEX parts_stream ON public.parts USING btree (stream_id) WHERE (stream_id IS NOT NULL);

CREATE INDEX pending_uploads_due ON public.pending_uploads USING btree (next_retry_at, chunk_id) WHERE (owner_task IS NULL);

CREATE INDEX pending_uploads_node ON public.pending_uploads USING btree (node_id) WHERE (node_id IS NOT NULL);

CREATE INDEX pending_uploads_retry ON public.pending_uploads USING btree (next_retry_at, owner_task) WHERE (owner_task IS NOT NULL);

CREATE INDEX pending_uploads_source_pack_id ON public.pending_uploads USING btree (source_pack_id) WHERE (source_pack_id IS NOT NULL);

CREATE INDEX pending_uploads_stream ON public.pending_uploads USING btree (stream_id, offset_bytes);

CREATE INDEX pending_uploads_task ON public.pending_uploads USING btree (owner_task) WHERE (owner_task IS NOT NULL);

CREATE INDEX physical_demand_expiry ON public.physical_demand_windows USING btree (hour_start, unit, physical_id);

CREATE INDEX physical_demand_recent ON public.physical_demand USING btree (last_read, unit, physical_id);

CREATE INDEX project_members_project ON public.project_members USING btree (project_id, user_id);

CREATE UNIQUE INDEX projects_builtin ON public.projects USING btree (builtin) WHERE builtin;

CREATE UNIQUE INDEX quota_credit ON public.quota_reservations USING btree (bucket_id, object_key, replaced_stream_id) WHERE (replaced_stream_id IS NOT NULL);

CREATE INDEX quota_reservations_bucket ON public.quota_reservations USING btree (bucket_id);

CREATE INDEX quota_writes_reservation ON public.quota_writes USING btree (reservation_id);

CREATE INDEX raw_processing_due ON public.raw_processing USING btree (next_attempt_at, stream_id);

CREATE INDEX raw_ranges_source ON public.raw_ranges USING btree (source_id);

CREATE INDEX raw_sources_cleanup ON public.raw_sources USING btree (storage_id, state, unreferenced_at, id);

CREATE UNIQUE INDEX raw_sources_content ON public.raw_sources USING btree (storage_id, content_hash, size);

CREATE INDEX raw_sources_owner ON public.raw_sources USING btree (owner_stream) WHERE (owner_stream IS NOT NULL);

CREATE INDEX raw_sources_processing ON public.raw_sources USING btree (processing_task);

CREATE INDEX raw_sources_sync ON public.raw_sources USING btree (id) WHERE ((durability = ANY (ARRAY['buffered'::text, 'volatile'::text])) AND (state = 'ready'::text) AND (quarantine_code IS NULL));

CREATE INDEX raw_uploads_due ON public.raw_uploads USING btree (next_attempt_at, source_id);

CREATE INDEX raw_uploads_node ON public.raw_uploads USING btree (node_id) WHERE (node_id IS NOT NULL);

CREATE INDEX redundancy_links_admission ON public.redundancy_links USING btree (source_bucket, synchronous, state, id);

CREATE UNIQUE INDEX redundancy_links_destination ON public.redundancy_links USING btree (source_bucket, target_domain);

CREATE INDEX redundancy_links_due ON public.redundancy_links USING btree (state, next_reconcile_at, id);

CREATE INDEX redundancy_links_external ON public.redundancy_links USING btree (external_bucket);

CREATE INDEX redundancy_links_source ON public.redundancy_links USING btree (source_bucket, id);

CREATE INDEX redundancy_links_source_domain ON public.redundancy_links USING btree (source_domain);

CREATE INDEX redundancy_links_target ON public.redundancy_links USING btree (target_bucket);

CREATE INDEX redundancy_links_target_domain ON public.redundancy_links USING btree (target_domain);

CREATE INDEX replica_publications_pin ON public.replica_publications USING btree (source_pin);

CREATE INDEX replica_publications_recovery ON public.replica_publications USING btree (phase, updated_at, id);

CREATE INDEX replica_targets_candidate ON public.replica_targets USING btree (candidate);

CREATE INDEX replica_targets_link ON public.replica_targets USING btree (link_id, phase, publication_id);

CREATE UNIQUE INDEX replica_targets_task ON public.replica_targets USING btree (task_id);

CREATE INDEX restore_item_origin ON public.journal_restore_items USING btree (job, source_bucket, origin_stream);

CREATE INDEX runtime_cluster_time ON public.runtime_samples USING btree (sampled_at DESC) WHERE ((data ->> 'scope'::text) = 'cluster'::text);

CREATE UNIQUE INDEX session_refresh_active ON public.session_refresh_tokens USING btree (session_id) WHERE (revoked_at IS NULL);

CREATE INDEX session_refresh_expiry ON public.session_refresh_tokens USING btree (expires_at) WHERE (revoked_at IS NULL);

CREATE INDEX sessions_expiry ON public.sessions USING btree (expires_at);

CREATE INDEX sessions_user ON public.sessions USING btree (user_id, created_at DESC, id);

CREATE INDEX staging_objects_created ON public.staging_objects USING btree (created_at, storage_id);

CREATE INDEX storage_backup_debt ON public.storage_backups USING btree (verified_at, created_at, id);

CREATE INDEX storage_backup_discard_dependencies ON public.storage_backup_discards USING btree ((((receipt #>> '{header,operation}'::text[]))::uuid), (((receipt #>> '{header,sequence}'::text[]))::bigint), (((receipt #>> '{header,shard}'::text[]))::integer)) WHERE ((NOT removed) AND (media_id <> ((receipt #>> '{header,media}'::text[]))::uuid));

CREATE INDEX storage_backup_discard_due ON public.storage_backup_discards USING btree (removed, ready_at, media_id, fragment_id);

CREATE INDEX storage_backup_discard_media_due ON public.storage_backup_discards USING btree (media_id, (((receipt #>> '{header,cluster}'::text[]))::uuid), ready_at, fragment_id) WHERE (NOT removed);

CREATE INDEX storage_backup_discard_witness_due ON public.storage_backup_discards USING btree (media_id, (((receipt #>> '{header,cluster}'::text[]))::uuid), witness_media, ready_at, fragment_id) WHERE (NOT removed);

CREATE INDEX storage_backup_location ON public.storage_backup_files USING btree (media_id, backup_id);

CREATE INDEX storage_backup_recheck ON public.storage_backup_files USING btree (backup_id, verified_at, sequence, shard);

CREATE INDEX storage_backup_scan_due ON public.storage_backup_scans USING btree (last_served, cluster_id);

CREATE INDEX storage_backup_scan_payload ON public.storage_payloads USING btree (cluster_id, state, operation);

CREATE INDEX storage_backup_scan_window ON public.storage_payloads USING btree (cluster_id, operation);

CREATE INDEX storage_fragment_media ON public.storage_fragments USING btree (media_id, operation);

CREATE INDEX storage_fragment_reclaim ON public.storage_fragments USING btree (operation, deleted, id);

CREATE INDEX storage_journal_pending ON public.storage_journal_sources USING btree (namespace_id, allocated_revision, revision, operation);

CREATE INDEX storage_move_due ON public.storage_member_moves USING btree (state, checked_at, id);

CREATE INDEX storage_move_handoff ON public.storage_member_moves USING btree (handoff_operation, state);

CREATE INDEX storage_move_source ON public.storage_member_moves USING btree (cluster_id, source_media, state);

CREATE INDEX storage_move_target ON public.storage_member_moves USING btree (cluster_id, target_media, state);

CREATE INDEX storage_objects_listing ON public.storage_objects USING btree (namespace_id, path COLLATE "C") WHERE (head IS NOT NULL);

CREATE INDEX storage_payload_collection ON public.storage_payloads USING btree (namespace_id, state, collect_after, operation);

CREATE INDEX storage_permits_active ON public.storage_permits USING btree (storage_id, direction, expires_at);

CREATE INDEX storage_recovery_entry_owner ON public.storage_recovery_entries USING btree (catalog, category, owner_id, id, "position");

CREATE INDEX storage_recovery_file_path ON public.storage_recovery_files USING btree (catalog, path_hash, publication_revision);

CREATE INDEX storage_repair_operation ON public.storage_repairs USING btree (operation, state, id);

CREATE INDEX storage_reservation_settlement ON public.storage_reservations USING btree (media_id, complete, accounting_boot, accounting_revision);

CREATE INDEX storage_reservation_totals ON public.storage_reservations USING btree (cluster_id, media_id);

CREATE INDEX storage_run_cluster ON public.storage_cluster_runs USING btree (cluster_id, state);

CREATE INDEX storage_run_due ON public.storage_cluster_runs USING btree (state, lease_until, id);

CREATE INDEX storages_cluster ON public.storages USING btree (cluster_id);

CREATE INDEX stream_lease_expiry ON public.stream_leases USING btree (expires_at);

CREATE INDEX stream_lease_stream ON public.stream_leases USING btree (stream_id, expires_at);

CREATE UNIQUE INDEX stream_write_lease ON public.stream_leases USING btree (stream_id) WHERE (lease_type = 'write'::text);

CREATE INDEX streams_cleanup ON public.streams USING btree (state, touched_at, id);

CREATE INDEX streams_publication ON public.streams USING btree (publication_id) WHERE (publication_id IS NOT NULL);

CREATE INDEX streams_task_owner ON public.streams USING btree (owner_task_id) WHERE (owner_task_id IS NOT NULL);

CREATE INDEX streams_writing ON public.streams USING btree (bucket_id, object_key) WHERE (state = 'writing'::text);

CREATE INDEX tasks_completed ON public.tasks USING btree (updated_at, id) WHERE (state = 'completed'::text);

CREATE INDEX tasks_lease_expiry ON public.tasks USING btree (lease_expires_at) WHERE (state = 'running'::text);

CREATE INDEX tasks_list ON public.tasks USING btree (created_at DESC, id DESC);

CREATE INDEX tasks_node_running ON public.tasks USING btree (lease_node_id, updated_at DESC, id) WHERE (state = 'running'::text);

CREATE INDEX tasks_parent_task ON public.tasks USING btree (parent_task_id) WHERE (parent_task_id IS NOT NULL);

CREATE INDEX tasks_policy_recent ON public.tasks USING btree (COALESCE((detail ->> 'policy'::text), task_type), created_at DESC, id DESC);

CREATE INDEX tasks_state_list ON public.tasks USING btree (state, created_at DESC, id DESC);

CREATE INDEX tasks_target_node ON public.tasks USING btree (target_node_id) WHERE (target_node_id IS NOT NULL);

CREATE INDEX tasks_work ON public.tasks USING btree (updated_at, id) WHERE (state = ANY (ARRAY['queued'::text, 'running'::text]));

CREATE INDEX tier_locations_storage ON public.tier_locations USING btree (storage_id, unit, physical_id);

CREATE INDEX tier_moves_owner ON public.tier_moves USING btree (bucket_id, phase, id);

CREATE INDEX tier_moves_source ON public.tier_moves USING btree (source_address, phase);

CREATE INDEX tier_scans_due ON public.tier_scans USING btree (next_scan, bucket_id);

CREATE INDEX time_item_next ON public.time_restore_items USING btree (plan_id, failed_attempts, item_state, object_key);

CREATE INDEX time_item_stream ON public.time_restore_items USING btree (source_stream);

CREATE INDEX time_item_target ON public.time_restore_items USING btree (target_key, plan_id);

CREATE INDEX time_plan_expiry ON public.time_restore_plans USING btree (phase, expires_us);

CREATE INDEX time_plan_target ON public.time_restore_plans USING btree (target_bucket, phase, id);

CREATE INDEX time_points_clock ON public.object_time_points USING btree (bucket_id, seen_us, seq);

CREATE INDEX time_points_stream ON public.object_time_points USING btree (stream_id);

CREATE INDEX token_bucket_grants_bucket ON public.token_bucket_grants USING btree (bucket_id, token_id);

CREATE INDEX token_external_bucket ON public.token_external_grants USING btree (bucket_id);

CREATE INDEX transfer_changes_source ON public.transfer_changes USING btree (source_version);

CREATE INDEX transfer_connections_external ON public.transfer_connections USING btree (external_id);

CREATE INDEX transfer_imports_part ON public.transfer_imports USING btree (part_stream);

CREATE INDEX transfer_items_candidate ON public.transfer_items USING btree (candidate);

CREATE INDEX transfer_items_receipt ON public.transfer_items USING btree (source_version, output_version) WHERE ((output_version IS NOT NULL) AND (error IS NULL) AND (state = ANY (ARRAY['completed'::text, 'skipped'::text])));

CREATE INDEX transfer_items_source_key ON public.transfer_items USING btree (task_id, source_key);

CREATE INDEX transfer_items_source_pin ON public.transfer_items USING btree (source_pin);

CREATE INDEX transfer_items_work ON public.transfer_items USING btree (task_id, state, id);

CREATE INDEX transfer_members_chunk ON public.transfer_members USING btree (source_chunk);

CREATE INDEX transfer_runs_creator ON public.transfer_runs USING btree (created_by, task_id);

CREATE INDEX transfer_sources_candidate ON public.transfer_sources USING btree (candidate);

CREATE INDEX transfer_sources_encoding ON public.transfer_sources USING btree (source_encoding);

CREATE INDEX transfer_sources_pack ON public.transfer_sources USING btree (source_pack);

CREATE INDEX transfer_sources_protection ON public.transfer_sources USING btree (source_type, source_id, task_id);

CREATE INDEX transfer_sources_raw ON public.transfer_sources USING btree (source_raw);

CREATE INDEX transfer_sources_work ON public.transfer_sources USING btree (task_id, state, source_type, source_id, batch_no) WHERE (state <> 'ready'::text);

CREATE INDEX transfer_subscriptions_bucket ON public.transfer_subscriptions USING btree (bucket_id) WHERE active;

CREATE INDEX upload_staging_storage ON public.upload_staging USING btree (storage_id);

CREATE INDEX uploads_bucket_transfers ON public.uploads USING btree (bucket_id, created_at DESC, id);

CREATE INDEX uploads_expiry ON public.uploads USING btree (state, touched_at, id);

CREATE INDEX uploads_finished ON public.uploads USING btree (touched_at, id) WHERE (state = ANY (ARRAY['completed'::text, 'aborted'::text]));

CREATE INDEX uploads_list ON public.uploads USING btree (bucket_id, object_key, id);

CREATE INDEX uploads_output ON public.uploads USING btree (output_stream) WHERE (output_stream IS NOT NULL);

CREATE INDEX uploads_raw_source ON public.uploads USING btree (raw_source_id) WHERE (raw_source_id IS NOT NULL);

CREATE INDEX uploads_transfers ON public.uploads USING btree (created_at DESC, id);

CREATE INDEX usage_history_snapshot ON public.usage_history USING btree (snapshot_at);

CREATE INDEX web_users_directory ON public.web_users USING btree (username COLLATE "C");

CREATE TRIGGER bucket_settings_revision BEFORE UPDATE OF cors, website_enabled, index_document, error_document, project_id, state, uploads_paused, public_base_url ON public.buckets FOR EACH ROW EXECUTE FUNCTION public.bucket_settings_revision();

CREATE TRIGGER buckets_change_gate AFTER INSERT ON public.buckets FOR EACH ROW EXECUTE FUNCTION public.mokyu_change_gate();

CREATE TRIGGER buckets_notify AFTER DELETE OR UPDATE ON public.buckets FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_bucket();

CREATE TRIGGER buckets_store_immutable BEFORE UPDATE OF storage_id ON public.buckets FOR EACH ROW EXECUTE FUNCTION public.prevent_bucket_store_change();

CREATE TRIGGER catalog_object BEFORE INSERT OR UPDATE OF stream_id ON public.objects FOR EACH ROW EXECUTE FUNCTION public.catalog_object();

CREATE TRIGGER catalog_stream AFTER UPDATE OF size, metadata, public_read, created_at ON public.streams FOR EACH ROW WHEN (((new.size IS DISTINCT FROM old.size) OR (new.metadata IS DISTINCT FROM old.metadata) OR (new.public_read IS DISTINCT FROM old.public_read) OR (new.created_at IS DISTINCT FROM old.created_at))) EXECUTE FUNCTION public.catalog_stream();

CREATE TRIGGER charge_time_stream AFTER INSERT OR DELETE ON public.time_retained_streams FOR EACH ROW EXECUTE FUNCTION public.charge_time_stream();

CREATE TRIGGER chunk_encodings_fingerprint BEFORE INSERT OR UPDATE OF storage_id, block_key_id, encryption_algorithm, standalone_compressed ON public.chunk_encodings FOR EACH ROW EXECUTE FUNCTION public.refresh_encoding_fingerprint();

CREATE TRIGGER chunk_locations_storage_binding BEFORE INSERT OR UPDATE OF chunk_id, storage_id ON public.chunk_encodings FOR EACH ROW EXECUTE FUNCTION public.validate_storage_binding();

CREATE TRIGGER credential_authorization BEFORE UPDATE OF enabled, secret_encrypted, project_id ON public.s3_credentials FOR EACH ROW EXECUTE FUNCTION public.advance_authorization_revision();

CREATE TRIGGER credential_expiration BEFORE UPDATE OF expires_at ON public.s3_credentials FOR EACH ROW EXECUTE FUNCTION public.advance_authorization_revision();

CREATE TRIGGER domain_settings_revision AFTER INSERT OR DELETE OR UPDATE ON public.bucket_domains FOR EACH ROW EXECUTE FUNCTION public.domain_settings_revision();

CREATE TRIGGER domains_notify AFTER INSERT OR DELETE OR UPDATE ON public.bucket_domains FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_domain();

CREATE TRIGGER encodings_notify AFTER UPDATE OF quarantine_code, quarantine_revision ON public.chunk_encodings FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_health();

CREATE TRIGGER external_member_authorization AFTER INSERT OR DELETE OR UPDATE ON public.member_external_grants FOR EACH ROW EXECUTE FUNCTION public.invalidate_member_authorization();

CREATE TRIGGER external_token_authorization AFTER INSERT OR DELETE OR UPDATE ON public.token_external_grants FOR EACH ROW EXECUTE FUNCTION public.invalidate_token_authorization();

CREATE TRIGGER grant_authorization AFTER INSERT OR DELETE OR UPDATE ON public.member_bucket_grants FOR EACH ROW EXECUTE FUNCTION public.invalidate_member_authorization();

CREATE TRIGGER journal_delete AFTER DELETE ON public.objects FOR EACH ROW WHEN ((old.stream_id IS NOT NULL)) EXECUTE FUNCTION public.journal_object_change();

CREATE TRIGGER journal_drop BEFORE DELETE ON public.buckets FOR EACH ROW EXECUTE FUNCTION public.journal_bucket_drop();

CREATE TRIGGER journal_insert AFTER INSERT ON public.objects FOR EACH ROW WHEN ((new.stream_id IS NOT NULL)) EXECUTE FUNCTION public.journal_object_change();

CREATE TRIGGER journal_stream AFTER UPDATE OF payload_revision, metadata, checksums, etag, size ON public.streams FOR EACH ROW EXECUTE FUNCTION public.journal_stream_change();

CREATE TRIGGER journal_time_insert AFTER INSERT ON public.object_time_points FOR EACH ROW EXECUTE FUNCTION public.journal_time_insert_fn();

CREATE TRIGGER journal_time_remove AFTER DELETE ON public.object_time_points FOR EACH ROW EXECUTE FUNCTION public.journal_time_remove_fn();

CREATE TRIGGER journal_update AFTER UPDATE ON public.objects FOR EACH ROW WHEN ((old.stream_id IS DISTINCT FROM new.stream_id)) EXECUTE FUNCTION public.journal_object_change();

CREATE TRIGGER journal_version_insert AFTER INSERT ON public.object_versions FOR EACH ROW EXECUTE FUNCTION public.journal_version_insert_fn();

CREATE TRIGGER journal_version_mode AFTER UPDATE ON public.buckets FOR EACH ROW WHEN ((old.version_mode <> new.version_mode)) EXECUTE FUNCTION public.journal_version_mode_fn();

CREATE TRIGGER journal_version_remove AFTER DELETE ON public.object_versions FOR EACH ROW EXECUTE FUNCTION public.journal_version_remove_fn();

CREATE TRIGGER member_authorization AFTER INSERT OR DELETE OR UPDATE ON public.project_members FOR EACH ROW EXECUTE FUNCTION public.invalidate_member_authorization();

CREATE TRIGGER multipart_tail_requested AFTER UPDATE OF requested ON public.multipart_tails FOR EACH ROW WHEN ((new.requested AND (NOT old.requested))) EXECUTE FUNCTION public.notify_multipart_tail();

CREATE TRIGGER node_directory_handoff_delete AFTER DELETE ON public.node_handoffs FOR EACH ROW WHEN ((old.state = 'offline_ready'::text)) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER node_directory_handoff_insert AFTER INSERT ON public.node_handoffs FOR EACH ROW WHEN ((new.state = 'offline_ready'::text)) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER node_directory_handoff_update AFTER UPDATE ON public.node_handoffs FOR EACH ROW WHEN (((old.state = 'offline_ready'::text) <> (new.state = 'offline_ready'::text))) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER node_directory_rotation_delete AFTER DELETE ON public.node_key_rotations FOR EACH ROW WHEN ((old.phase = 'fencing'::text)) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER node_directory_rotation_insert AFTER INSERT ON public.node_key_rotations FOR EACH ROW WHEN ((new.phase = 'fencing'::text)) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER node_directory_rotation_update AFTER UPDATE ON public.node_key_rotations FOR EACH ROW WHEN (((old.phase = 'fencing'::text) <> (new.phase = 'fencing'::text))) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER node_handoff_changed AFTER INSERT OR UPDATE ON public.node_handoffs FOR EACH ROW EXECUTE FUNCTION public.notify_node_handoff();

CREATE TRIGGER nodes_directory_delete AFTER DELETE ON public.nodes FOR EACH ROW WHEN ((old.node_endpoint IS NOT NULL)) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint, enabled, credential_generation, endpoint_generation ON public.nodes FOR EACH ROW WHEN ((((old.node_endpoint IS NOT NULL) OR (new.node_endpoint IS NOT NULL)) AND ((old.node_endpoint IS DISTINCT FROM new.node_endpoint) OR (old.enabled <> new.enabled) OR (old.credential_generation <> new.credential_generation) OR (old.endpoint_generation IS DISTINCT FROM new.endpoint_generation)))) EXECUTE FUNCTION public.bump_node_directory();

CREATE TRIGGER objects_capture AFTER INSERT OR DELETE OR UPDATE OF stream_id ON public.objects FOR EACH ROW EXECUTE FUNCTION public.mokyu_capture_object();

CREATE TRIGGER objects_notify AFTER INSERT OR DELETE OR UPDATE OF stream_id ON public.objects FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_object();

CREATE TRIGGER pack_extents_delete AFTER DELETE ON public.extents REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.enqueue_pack_extents();

CREATE TRIGGER pack_extents_insert AFTER INSERT ON public.extents REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.enqueue_pack_extents();

CREATE TRIGGER pack_extents_update AFTER UPDATE ON public.extents REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.enqueue_pack_extents();

CREATE TRIGGER pack_members_storage_binding BEFORE INSERT OR UPDATE OF pack_id, chunk_id ON public.pack_members FOR EACH ROW EXECUTE FUNCTION public.validate_pack_member_binding();

CREATE TRIGGER pack_stream_ready AFTER UPDATE OF state ON public.streams FOR EACH ROW EXECUTE FUNCTION public.enqueue_pack_stream();

CREATE TRIGGER packs_fingerprint BEFORE INSERT OR UPDATE OF storage_id, block_key_id, encryption_algorithm, pack_compressed, member_count ON public.packs FOR EACH ROW EXECUTE FUNCTION public.refresh_pack_fingerprint();

CREATE TRIGGER packs_notify AFTER UPDATE OF quarantine_code, quarantine_revision ON public.packs FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_health();

CREATE TRIGGER profiles_notify AFTER DELETE OR UPDATE ON public.storage_profiles FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_storage();

CREATE TRIGGER quota_bucket AFTER INSERT OR DELETE OR UPDATE OF project_id ON public.buckets FOR EACH ROW EXECUTE FUNCTION public.quota_bucket();

CREATE TRIGGER quota_object AFTER INSERT OR DELETE OR UPDATE OF stream_id, write_token ON public.objects FOR EACH ROW EXECUTE FUNCTION public.quota_object();

CREATE TRIGGER quota_part BEFORE INSERT OR DELETE OR UPDATE ON public.parts FOR EACH ROW EXECUTE FUNCTION public.quota_part();

CREATE TRIGGER quota_project AFTER INSERT OR DELETE ON public.projects FOR EACH ROW EXECUTE FUNCTION public.quota_project();

CREATE TRIGGER quota_stream_delete BEFORE DELETE ON public.streams FOR EACH ROW EXECUTE FUNCTION public.quota_stream_end();

CREATE TRIGGER quota_stream_end AFTER UPDATE OF state ON public.streams FOR EACH ROW EXECUTE FUNCTION public.quota_stream_end();

CREATE TRIGGER quota_upload_delete BEFORE DELETE ON public.uploads FOR EACH ROW EXECUTE FUNCTION public.quota_upload_end();

CREATE TRIGGER quota_upload_end AFTER UPDATE OF state ON public.uploads FOR EACH ROW EXECUTE FUNCTION public.quota_upload_end();

CREATE TRIGGER quota_version AFTER INSERT OR DELETE ON public.object_versions FOR EACH ROW EXECUTE FUNCTION public.quota_version();

CREATE TRIGGER raw_notify AFTER UPDATE OF quarantine_code ON public.raw_sources FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_health();

CREATE TRIGGER redundancy_links_required AFTER INSERT OR DELETE OR UPDATE OF synchronous, state ON public.redundancy_links FOR EACH ROW EXECUTE FUNCTION public.count_required_targets();

CREATE TRIGGER service_grant_authorization AFTER INSERT OR DELETE OR UPDATE ON public.s3_credential_grants FOR EACH ROW EXECUTE FUNCTION public.invalidate_service_authorization();

CREATE TRIGGER storage_discard_dependency BEFORE INSERT OR UPDATE OF media_id, receipt, removed ON public.storage_backup_discards FOR EACH ROW EXECUTE FUNCTION public.set_storage_discard_dependency();

CREATE TRIGGER storage_discard_file_mapping AFTER UPDATE OF media_id, verified_at ON public.storage_backup_files FOR EACH ROW WHEN (((old.media_id <> new.media_id) OR ((old.verified_at IS NULL) <> (new.verified_at IS NULL)))) EXECUTE FUNCTION public.refresh_storage_discard_dependencies();

CREATE TRIGGER storage_discard_file_presence AFTER INSERT OR DELETE ON public.storage_backup_files FOR EACH ROW EXECUTE FUNCTION public.refresh_storage_discard_dependencies();

CREATE TRIGGER storage_discard_move_delete AFTER DELETE ON public.storage_backup_moves FOR EACH ROW WHEN (old.removed) EXECUTE FUNCTION public.refresh_storage_discard_dependencies();

CREATE TRIGGER storage_discard_move_insert AFTER INSERT ON public.storage_backup_moves FOR EACH ROW WHEN (new.removed) EXECUTE FUNCTION public.refresh_storage_discard_dependencies();

CREATE TRIGGER storage_discard_move_state AFTER UPDATE OF copied, removed, receipt ON public.storage_backup_moves FOR EACH ROW WHEN ((old.removed OR new.removed)) EXECUTE FUNCTION public.refresh_storage_discard_dependencies();

CREATE TRIGGER storages_block_key_validate BEFORE INSERT OR UPDATE OF block_key_id ON public.storages FOR EACH ROW EXECUTE FUNCTION public.validate_store_current_key();

CREATE TRIGGER storages_notify AFTER DELETE OR UPDATE ON public.storages FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_storage();

CREATE TRIGGER streams_capture AFTER UPDATE OF public_read, metadata, checksums, etag, size, payload_type ON public.streams FOR EACH ROW WHEN (((new.state = 'ready'::text) AND (new.stream_type = 'object'::text) AND ((old.public_read IS DISTINCT FROM new.public_read) OR (old.metadata IS DISTINCT FROM new.metadata) OR (old.checksums IS DISTINCT FROM new.checksums) OR (old.etag IS DISTINCT FROM new.etag) OR (old.size IS DISTINCT FROM new.size) OR (old.payload_type IS DISTINCT FROM new.payload_type)))) EXECUTE FUNCTION public.mokyu_capture_stream();

CREATE TRIGGER streams_clear_write_lease AFTER UPDATE OF state ON public.streams FOR EACH ROW EXECUTE FUNCTION public.clear_stream_write_lease();

CREATE TRIGGER streams_notify AFTER UPDATE OF public_read, metadata, etag, size, payload_revision ON public.streams FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_stream();

CREATE TRIGGER tier_location_notice AFTER INSERT OR DELETE OR UPDATE OF generation ON public.tier_locations FOR EACH ROW EXECUTE FUNCTION public.mokyu_notify_tier();

CREATE TRIGGER time_capture AFTER INSERT OR UPDATE OF stream_id ON public.objects FOR EACH ROW EXECUTE FUNCTION public.capture_time_point();

CREATE TRIGGER token_authorization BEFORE UPDATE OF system, expires_at, revoked_at ON public.api_tokens FOR EACH ROW EXECUTE FUNCTION public.advance_authorization_revision();

CREATE TRIGGER token_grant_authorization AFTER INSERT OR DELETE OR UPDATE ON public.token_bucket_grants FOR EACH ROW EXECUTE FUNCTION public.invalidate_token_authorization();

CREATE TRIGGER transfer_changes_backlog AFTER INSERT OR DELETE ON public.transfer_changes FOR EACH ROW EXECUTE FUNCTION public.count_redundancy_changes();

CREATE TRIGGER user_authorization BEFORE UPDATE OF role, enabled, password_hash ON public.web_users FOR EACH ROW EXECUTE FUNCTION public.advance_authorization_revision();

CREATE TRIGGER version_write_receipt AFTER INSERT ON public.object_versions FOR EACH ROW WHEN (((new.seq > 0) AND (new.stream_id IS NOT NULL))) EXECUTE FUNCTION public.version_write_receipt();

CREATE TRIGGER versions_capture AFTER INSERT OR UPDATE OF stream_id ON public.objects FOR EACH ROW EXECUTE FUNCTION public.capture_object_version();

CREATE TRIGGER zz_time_old_head AFTER UPDATE OF stream_id ON public.objects FOR EACH ROW WHEN (((old.stream_id IS DISTINCT FROM new.stream_id) AND (old.stream_id IS NOT NULL))) EXECUTE FUNCTION public.retain_time_stream();

CREATE TRIGGER zz_time_old_version AFTER DELETE ON public.object_versions FOR EACH ROW WHEN ((old.stream_id IS NOT NULL)) EXECUTE FUNCTION public.retain_time_stream();

ALTER TABLE ONLY public.api_tokens
    ADD CONSTRAINT api_tokens_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.web_users(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.bucket_change_gates
    ADD CONSTRAINT bucket_change_gates_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.bucket_mirroring
    ADD CONSTRAINT bucket_mirroring_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.bucket_tiering
    ADD CONSTRAINT bucket_tiering_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.bucket_tiering
    ADD CONSTRAINT bucket_tiering_cold_storage_fkey FOREIGN KEY (cold_storage) REFERENCES public.storages(id);

ALTER TABLE ONLY public.bucket_tiering
    ADD CONSTRAINT bucket_tiering_hot_storage_fkey FOREIGN KEY (hot_storage) REFERENCES public.storages(id);

ALTER TABLE ONLY public.bucket_time_windows
    ADD CONSTRAINT bucket_time_windows_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.buckets
    ADD CONSTRAINT buckets_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id);

ALTER TABLE ONLY public.buckets
    ADD CONSTRAINT buckets_store_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.cache_pins
    ADD CONSTRAINT cache_pins_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.pending_uploads(chunk_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.chunk_access_stats
    ADD CONSTRAINT chunk_access_stats_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.chunk_access_windows
    ADD CONSTRAINT chunk_access_windows_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.chunk_encodings
    ADD CONSTRAINT chunk_encodings_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.chunk_encodings
    ADD CONSTRAINT chunk_encodings_owner_stream_fkey FOREIGN KEY (owner_stream) REFERENCES public.streams(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.chunk_encodings
    ADD CONSTRAINT chunk_locations_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.chunk_encodings
    ADD CONSTRAINT chunk_locations_owner_task_fkey FOREIGN KEY (owner_task) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.chunk_encodings
    ADD CONSTRAINT chunk_locations_store_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.chunks
    ADD CONSTRAINT chunks_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.chunks
    ADD CONSTRAINT chunks_owner_stream_fkey FOREIGN KEY (owner_stream) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.chunks
    ADD CONSTRAINT chunks_pack_id_fkey FOREIGN KEY (pack_id) REFERENCES public.packs(id);

ALTER TABLE ONLY public.chunks
    ADD CONSTRAINT chunks_store_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.s3_credentials
    ADD CONSTRAINT credentials_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.web_users(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.s3_credentials
    ADD CONSTRAINT credentials_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id);

ALTER TABLE ONLY public.bucket_domains
    ADD CONSTRAINT domains_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.extents
    ADD CONSTRAINT extents_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id);

ALTER TABLE ONLY public.extents
    ADD CONSTRAINT extents_fragment_id_fkey FOREIGN KEY (fragment_id) REFERENCES public.fragments(id);

ALTER TABLE ONLY public.extents
    ADD CONSTRAINT extents_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.external_buckets
    ADD CONSTRAINT external_buckets_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id);

ALTER TABLE ONLY public.external_tests
    ADD CONSTRAINT external_tests_external_id_fkey FOREIGN KEY (external_id) REFERENCES public.external_buckets(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.external_tests
    ADD CONSTRAINT external_tests_id_fkey FOREIGN KEY (id) REFERENCES public.tasks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.fragments
    ADD CONSTRAINT fragments_file_id_fkey FOREIGN KEY (file_id) REFERENCES public.multipart_files(id);

ALTER TABLE ONLY public.fragments
    ADD CONSTRAINT fragments_owner_stream_fkey FOREIGN KEY (owner_stream) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.fragments
    ADD CONSTRAINT fragments_staging_storage_fkey FOREIGN KEY (staging_storage_id) REFERENCES public.storages(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.s3_credential_grants
    ADD CONSTRAINT grants_access_key_fkey FOREIGN KEY (access_key) REFERENCES public.s3_credentials(access_key_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.s3_credential_grants
    ADD CONSTRAINT grants_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.image_styles
    ADD CONSTRAINT image_styles_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.integrity_issues
    ADD CONSTRAINT integrity_issues_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.integrity_packs
    ADD CONSTRAINT integrity_packs_pack_id_fkey FOREIGN KEY (pack_id) REFERENCES public.packs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.integrity_packs
    ADD CONSTRAINT integrity_packs_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.journal_buckets
    ADD CONSTRAINT journal_buckets_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.journal_dictionary
    ADD CONSTRAINT journal_dictionary_first_file_fkey FOREIGN KEY (first_file) REFERENCES public.journal_files(id);

ALTER TABLE ONLY public.journal_drafts
    ADD CONSTRAINT journal_drafts_bucket_id_seq_fkey FOREIGN KEY (bucket_id, seq) REFERENCES public.journal_entries(bucket_id, seq);

ALTER TABLE ONLY public.journal_entries
    ADD CONSTRAINT journal_entries_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.journal_buckets(bucket_id);

ALTER TABLE ONLY public.journal_entries
    ADD CONSTRAINT journal_entries_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id);

ALTER TABLE ONLY public.journal_file_entries
    ADD CONSTRAINT journal_file_entries_bucket_id_seq_fkey FOREIGN KEY (bucket_id, seq) REFERENCES public.journal_entries(bucket_id, seq);

ALTER TABLE ONLY public.journal_file_entries
    ADD CONSTRAINT journal_file_entries_file_id_fkey FOREIGN KEY (file_id) REFERENCES public.journal_files(id);

ALTER TABLE ONLY public.journal_file_frames
    ADD CONSTRAINT journal_file_frames_file_id_fkey FOREIGN KEY (file_id) REFERENCES public.journal_files(id);

ALTER TABLE ONLY public.journal_files
    ADD CONSTRAINT journal_files_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.journal_stores(storage_id);

ALTER TABLE ONLY public.journal_holds
    ADD CONSTRAINT journal_holds_block_key_fkey FOREIGN KEY (block_key) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.journal_holds
    ADD CONSTRAINT journal_holds_bucket_id_seq_fkey FOREIGN KEY (bucket_id, seq) REFERENCES public.journal_entries(bucket_id, seq);

ALTER TABLE ONLY public.journal_holds
    ADD CONSTRAINT journal_holds_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.journal_parts
    ADD CONSTRAINT journal_parts_file_id_fkey FOREIGN KEY (file_id) REFERENCES public.journal_files(id);

ALTER TABLE ONLY public.journal_restore_buckets
    ADD CONSTRAINT journal_restore_buckets_job_fkey FOREIGN KEY (job) REFERENCES public.journal_recoveries(id);

ALTER TABLE ONLY public.journal_restore_items
    ADD CONSTRAINT journal_restore_items_job_source_bucket_fkey FOREIGN KEY (job, source_bucket) REFERENCES public.journal_restore_buckets(job, source_bucket);

ALTER TABLE ONLY public.journal_restore_materials
    ADD CONSTRAINT journal_restore_materials_job_fkey FOREIGN KEY (job) REFERENCES public.journal_recoveries(id);

ALTER TABLE ONLY public.journal_restore_orphans
    ADD CONSTRAINT journal_restore_orphans_job_fkey FOREIGN KEY (job) REFERENCES public.journal_recoveries(id);

ALTER TABLE ONLY public.journal_restore_ranges
    ADD CONSTRAINT journal_restore_ranges_job_source_bucket_object_key_fkey FOREIGN KEY (job, source_bucket, object_key) REFERENCES public.journal_restore_items(job, source_bucket, object_key) ON DELETE CASCADE;

ALTER TABLE ONLY public.journal_restore_scopes
    ADD CONSTRAINT journal_restore_scopes_job_fkey FOREIGN KEY (job) REFERENCES public.journal_recoveries(id);

ALTER TABLE ONLY public.journal_snapshot_buckets
    ADD CONSTRAINT journal_snapshot_buckets_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.journal_snapshots(id);

ALTER TABLE ONLY public.journal_snapshot_members
    ADD CONSTRAINT journal_snapshot_members_owner_family_fkey FOREIGN KEY (owner, family) REFERENCES public.journal_snapshot_pages(owner, page_no);

ALTER TABLE ONLY public.journal_snapshot_pages
    ADD CONSTRAINT journal_snapshot_pages_owner_fkey FOREIGN KEY (owner) REFERENCES public.journal_snapshots(id);

ALTER TABLE ONLY public.journal_snapshot_refs
    ADD CONSTRAINT journal_snapshot_refs_owner_page_no_fkey FOREIGN KEY (owner, page_no) REFERENCES public.journal_snapshot_pages(owner, page_no);

ALTER TABLE ONLY public.journal_snapshot_refs
    ADD CONSTRAINT journal_snapshot_refs_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.journal_snapshots(id);

ALTER TABLE ONLY public.journal_snapshot_work
    ADD CONSTRAINT journal_snapshot_work_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.journal_snapshots(id);

ALTER TABLE ONLY public.journal_snapshots
    ADD CONSTRAINT journal_snapshots_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.journal_stores(storage_id);

ALTER TABLE ONLY public.journal_stores
    ADD CONSTRAINT journal_stores_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.maintenance_previews
    ADD CONSTRAINT maintenance_previews_actor_id_fkey FOREIGN KEY (actor_id) REFERENCES public.web_users(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_previews
    ADD CONSTRAINT maintenance_previews_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.maintenance_previews
    ADD CONSTRAINT maintenance_previews_token_id_fkey FOREIGN KEY (token_id) REFERENCES public.api_tokens(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.media_operations
    ADD CONSTRAINT media_operations_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.web_users(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.member_external_grants
    ADD CONSTRAINT member_external_grants_bucket_id_project_id_fkey FOREIGN KEY (bucket_id, project_id) REFERENCES public.external_buckets(id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.member_external_grants
    ADD CONSTRAINT member_external_grants_user_id_project_id_fkey FOREIGN KEY (user_id, project_id) REFERENCES public.project_members(user_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.member_bucket_grants
    ADD CONSTRAINT member_grants_bucket_id_project_id_fkey FOREIGN KEY (bucket_id, project_id) REFERENCES public.buckets(id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.member_bucket_grants
    ADD CONSTRAINT member_grants_user_id_project_id_fkey FOREIGN KEY (user_id, project_id) REFERENCES public.project_members(user_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.mirroring_keys
    ADD CONSTRAINT mirroring_keys_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.mirroring_keys
    ADD CONSTRAINT mirroring_keys_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.multipart_carriers
    ADD CONSTRAINT multipart_carriers_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.multipart_carriers
    ADD CONSTRAINT multipart_carriers_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.multipart_carriers
    ADD CONSTRAINT multipart_carriers_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.multipart_files
    ADD CONSTRAINT multipart_files_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.multipart_files
    ADD CONSTRAINT multipart_files_source_id_fkey FOREIGN KEY (source_id) REFERENCES public.raw_sources(id);

ALTER TABLE ONLY public.multipart_files
    ADD CONSTRAINT multipart_files_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.multipart_files
    ADD CONSTRAINT multipart_files_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.multipart_tails
    ADD CONSTRAINT multipart_tails_fragment_id_fkey FOREIGN KEY (fragment_id) REFERENCES public.fragments(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.multipart_tails
    ADD CONSTRAINT multipart_tails_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.multipart_tails
    ADD CONSTRAINT multipart_tails_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_access
    ADD CONSTRAINT node_access_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_boots
    ADD CONSTRAINT node_boots_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_completion_parts
    ADD CONSTRAINT node_completion_parts_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.node_completions(upload_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_completions
    ADD CONSTRAINT node_completions_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_handoffs
    ADD CONSTRAINT node_handoffs_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_key_rotations
    ADD CONSTRAINT node_key_rotations_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_multipart_operations
    ADD CONSTRAINT node_multipart_operations_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_native_work
    ADD CONSTRAINT node_native_work_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_native_work
    ADD CONSTRAINT node_native_work_read_lease_fkey FOREIGN KEY (read_lease) REFERENCES public.stream_leases(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.node_native_work
    ADD CONSTRAINT node_native_work_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.node_notices
    ADD CONSTRAINT node_notices_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.notification_consumers(node_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_object_changes
    ADD CONSTRAINT node_object_changes_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_read_permits
    ADD CONSTRAINT node_read_permits_read_id_fkey FOREIGN KEY (read_id) REFERENCES public.node_reads(read_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_read_permits
    ADD CONSTRAINT node_read_permits_token_fkey FOREIGN KEY (token) REFERENCES public.storage_permits(token) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_read_sources
    ADD CONSTRAINT node_read_sources_window_id_fkey FOREIGN KEY (window_id) REFERENCES public.node_read_windows(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_read_windows
    ADD CONSTRAINT node_read_windows_read_id_fkey FOREIGN KEY (read_id) REFERENCES public.node_reads(read_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_reads
    ADD CONSTRAINT node_reads_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.node_reads
    ADD CONSTRAINT node_reads_read_id_fkey FOREIGN KEY (read_id) REFERENCES public.stream_leases(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_reports
    ADD CONSTRAINT node_reports_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_runtime_samples
    ADD CONSTRAINT node_runtime_samples_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_sessions
    ADD CONSTRAINT node_sessions_node_id_boot_id_fkey FOREIGN KEY (node_id, boot_id) REFERENCES public.node_boots(node_id, boot_id);

ALTER TABLE ONLY public.node_sessions
    ADD CONSTRAINT node_sessions_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_work
    ADD CONSTRAINT node_work_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_work
    ADD CONSTRAINT node_work_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.node_write_batches
    ADD CONSTRAINT node_write_batches_node_id_operation_id_fkey FOREIGN KEY (node_id, operation_id) REFERENCES public.node_writes(node_id, operation_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_write_local
    ADD CONSTRAINT node_write_local_node_id_operation_id_fkey FOREIGN KEY (node_id, operation_id) REFERENCES public.node_writes(node_id, operation_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_write_permits
    ADD CONSTRAINT node_write_permits_node_id_operation_id_batch_id_fkey FOREIGN KEY (node_id, operation_id, batch_id) REFERENCES public.node_write_batches(node_id, operation_id, batch_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_write_permits
    ADD CONSTRAINT node_write_permits_node_id_operation_id_fkey FOREIGN KEY (node_id, operation_id) REFERENCES public.node_writes(node_id, operation_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_write_permits
    ADD CONSTRAINT node_write_permits_token_fkey FOREIGN KEY (token) REFERENCES public.storage_permits(token) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_write_raw
    ADD CONSTRAINT node_write_raw_node_id_operation_id_fkey FOREIGN KEY (node_id, operation_id) REFERENCES public.node_writes(node_id, operation_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_write_tails
    ADD CONSTRAINT node_write_tails_node_id_operation_id_fkey FOREIGN KEY (node_id, operation_id) REFERENCES public.node_writes(node_id, operation_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_lease_id_fkey FOREIGN KEY (lease_id) REFERENCES public.stream_leases(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.node_writes
    ADD CONSTRAINT node_writes_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.nonce_counters
    ADD CONSTRAINT nonce_counters_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.nonce_observations
    ADD CONSTRAINT nonce_observations_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.notification_consumers
    ADD CONSTRAINT notification_consumers_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.notification_targets
    ADD CONSTRAINT notification_targets_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.object_time_points
    ADD CONSTRAINT object_time_points_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.bucket_time_windows(bucket_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.object_time_points
    ADD CONSTRAINT object_time_points_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id);

ALTER TABLE ONLY public.object_version_clocks
    ADD CONSTRAINT object_version_clocks_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.object_versions
    ADD CONSTRAINT object_versions_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.object_versions
    ADD CONSTRAINT object_versions_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id);

ALTER TABLE ONLY public.object_write_receipts
    ADD CONSTRAINT object_write_receipts_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.objects
    ADD CONSTRAINT objects_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.objects
    ADD CONSTRAINT objects_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id);

ALTER TABLE ONLY public.pack_access_windows
    ADD CONSTRAINT pack_access_windows_pack_id_fkey FOREIGN KEY (pack_id) REFERENCES public.packs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_changes
    ADD CONSTRAINT pack_changes_pack_id_fkey FOREIGN KEY (pack_id) REFERENCES public.packs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_inputs
    ADD CONSTRAINT pack_inputs_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id);

ALTER TABLE ONLY public.pack_inputs
    ADD CONSTRAINT pack_inputs_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_maintenance
    ADD CONSTRAINT pack_maintenance_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_member_access_windows
    ADD CONSTRAINT pack_member_access_windows_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_member_access_windows
    ADD CONSTRAINT pack_member_access_windows_pack_id_fkey FOREIGN KEY (pack_id) REFERENCES public.packs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_members
    ADD CONSTRAINT pack_members_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.pack_members
    ADD CONSTRAINT pack_members_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_members
    ADD CONSTRAINT pack_members_pack_id_fkey FOREIGN KEY (pack_id) REFERENCES public.packs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_read_shapes
    ADD CONSTRAINT pack_read_shapes_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pack_repack_queue
    ADD CONSTRAINT pack_repack_queue_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.packs
    ADD CONSTRAINT packs_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.packs
    ADD CONSTRAINT packs_owner_task_fkey FOREIGN KEY (owner_task) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.packs
    ADD CONSTRAINT packs_store_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.parts
    ADD CONSTRAINT parts_remote_node_id_fkey FOREIGN KEY (remote_node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.parts
    ADD CONSTRAINT parts_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id);

ALTER TABLE ONLY public.parts
    ADD CONSTRAINT parts_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_chunk_id_fkey FOREIGN KEY (chunk_id) REFERENCES public.chunks(id);

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_owner_task_fkey FOREIGN KEY (owner_task) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_source_pack_fkey FOREIGN KEY (source_pack_id) REFERENCES public.packs(id);

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_staging_storage_fkey FOREIGN KEY (staging_storage_id) REFERENCES public.storages(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.pending_uploads
    ADD CONSTRAINT pending_uploads_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.project_members
    ADD CONSTRAINT project_members_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_members
    ADD CONSTRAINT project_members_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.web_users(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_output_stream_fkey FOREIGN KEY (result_stream_id) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.quota_reservations
    ADD CONSTRAINT quota_reservations_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.quota_writes
    ADD CONSTRAINT quota_writes_reservation_id_fkey FOREIGN KEY (reservation_id) REFERENCES public.quota_reservations(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.quota_writes
    ADD CONSTRAINT quota_writes_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.raw_page_groups
    ADD CONSTRAINT raw_page_groups_source_id_fkey FOREIGN KEY (source_id) REFERENCES public.raw_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.raw_processing
    ADD CONSTRAINT raw_processing_source_id_fkey FOREIGN KEY (source_id) REFERENCES public.raw_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.raw_processing
    ADD CONSTRAINT raw_processing_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.raw_ranges
    ADD CONSTRAINT raw_ranges_source_id_fkey FOREIGN KEY (source_id) REFERENCES public.raw_sources(id);

ALTER TABLE ONLY public.raw_ranges
    ADD CONSTRAINT raw_ranges_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.raw_sources
    ADD CONSTRAINT raw_sources_owner_stream_fkey FOREIGN KEY (owner_stream) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.raw_sources
    ADD CONSTRAINT raw_sources_processing_task_fkey FOREIGN KEY (processing_task) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.raw_sources
    ADD CONSTRAINT raw_sources_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.raw_uploads
    ADD CONSTRAINT raw_uploads_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.raw_uploads
    ADD CONSTRAINT raw_uploads_source_id_fkey FOREIGN KEY (source_id) REFERENCES public.raw_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.redundancy_backlogs
    ADD CONSTRAINT redundancy_backlogs_id_fkey FOREIGN KEY (id) REFERENCES public.redundancy_links(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.redundancy_links
    ADD CONSTRAINT redundancy_links_external_bucket_fkey FOREIGN KEY (external_bucket) REFERENCES public.external_buckets(id);

ALTER TABLE ONLY public.redundancy_links
    ADD CONSTRAINT redundancy_links_id_fkey FOREIGN KEY (id) REFERENCES public.transfer_runs(task_id);

ALTER TABLE ONLY public.redundancy_links
    ADD CONSTRAINT redundancy_links_source_bucket_fkey FOREIGN KEY (source_bucket) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.redundancy_links
    ADD CONSTRAINT redundancy_links_target_bucket_fkey FOREIGN KEY (target_bucket) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.replica_publications
    ADD CONSTRAINT replica_publications_source_bucket_fkey FOREIGN KEY (source_bucket) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.replica_publications
    ADD CONSTRAINT replica_publications_source_pin_fkey FOREIGN KEY (source_pin) REFERENCES public.streams(id);

ALTER TABLE ONLY public.replica_targets
    ADD CONSTRAINT replica_targets_candidate_fkey FOREIGN KEY (candidate) REFERENCES public.streams(id);

ALTER TABLE ONLY public.replica_targets
    ADD CONSTRAINT replica_targets_publication_id_fkey FOREIGN KEY (publication_id) REFERENCES public.replica_publications(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.replica_targets
    ADD CONSTRAINT replica_targets_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.replica_targets
    ADD CONSTRAINT replica_targets_target_bucket_fkey FOREIGN KEY (target_bucket) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.replica_targets
    ADD CONSTRAINT replica_targets_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id);

ALTER TABLE ONLY public.runtime_settings
    ADD CONSTRAINT runtime_settings_updated_by_fkey FOREIGN KEY (updated_by_user_id) REFERENCES public.web_users(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.session_refresh_tokens
    ADD CONSTRAINT session_refresh_tokens_replaced_by_fkey FOREIGN KEY (replaced_by) REFERENCES public.session_refresh_tokens(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.session_refresh_tokens
    ADD CONSTRAINT session_refresh_tokens_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.sessions(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.web_users(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.staging_objects
    ADD CONSTRAINT staging_objects_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_backup_files
    ADD CONSTRAINT storage_backup_file_slot FOREIGN KEY (backup_id) REFERENCES public.storage_backups(id);

ALTER TABLE ONLY public.storage_backup_moves
    ADD CONSTRAINT storage_backup_move_job FOREIGN KEY (job_id) REFERENCES public.storage_member_moves(id);

ALTER TABLE ONLY public.storage_backup_moves
    ADD CONSTRAINT storage_backup_move_slot FOREIGN KEY (backup_id) REFERENCES public.storage_backups(id);

ALTER TABLE ONLY public.storage_backups
    ADD CONSTRAINT storage_backup_payload FOREIGN KEY (operation) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_backup_scans
    ADD CONSTRAINT storage_backup_scan_cluster FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_cluster_history
    ADD CONSTRAINT storage_cluster_history_cluster_id_fkey FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_devices
    ADD CONSTRAINT storage_devices_cluster_id_fkey FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_devices
    ADD CONSTRAINT storage_devices_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.nodes(id);

ALTER TABLE ONLY public.storage_fragments
    ADD CONSTRAINT storage_fragment_operation FOREIGN KEY (operation) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.usage_history
    ADD CONSTRAINT storage_history_scope_id_fkey FOREIGN KEY (scope_id) REFERENCES public.usage_summary(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_journal_sources
    ADD CONSTRAINT storage_journal_source_file FOREIGN KEY (file_id) REFERENCES public.journal_files(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.storage_journal_sources
    ADD CONSTRAINT storage_journal_source_payload FOREIGN KEY (operation) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_maintenance
    ADD CONSTRAINT storage_maintenance_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_member_moves
    ADD CONSTRAINT storage_move_cluster FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_object_writes
    ADD CONSTRAINT storage_object_writes_operation_fkey FOREIGN KEY (operation) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_object_writes
    ADD CONSTRAINT storage_object_writes_previous_fkey FOREIGN KEY (previous) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_objects
    ADD CONSTRAINT storage_objects_head_fkey FOREIGN KEY (head) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_objects
    ADD CONSTRAINT storage_objects_pending_fkey FOREIGN KEY (pending) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_payloads
    ADD CONSTRAINT storage_payload_cluster FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_profiles
    ADD CONSTRAINT storage_profiles_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_rate_state
    ADD CONSTRAINT storage_rate_state_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_recovery_cursors
    ADD CONSTRAINT storage_recovery_cursor_catalog FOREIGN KEY (catalog) REFERENCES public.storage_recovery_catalogs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_recovery_entries
    ADD CONSTRAINT storage_recovery_entry_catalog FOREIGN KEY (catalog) REFERENCES public.storage_recovery_catalogs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_recovery_files
    ADD CONSTRAINT storage_recovery_file_catalog FOREIGN KEY (catalog) REFERENCES public.storage_recovery_catalogs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_recovery_objects
    ADD CONSTRAINT storage_recovery_object_catalog FOREIGN KEY (catalog) REFERENCES public.storage_recovery_catalogs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_recovery_shards
    ADD CONSTRAINT storage_recovery_shard_catalog FOREIGN KEY (catalog) REFERENCES public.storage_recovery_catalogs(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storage_repairs
    ADD CONSTRAINT storage_repair_payload FOREIGN KEY (operation) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_reservations
    ADD CONSTRAINT storage_reservation_cluster FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_reservations
    ADD CONSTRAINT storage_reservation_payload FOREIGN KEY (operation) REFERENCES public.storage_payloads(operation);

ALTER TABLE ONLY public.storage_cluster_runs
    ADD CONSTRAINT storage_run_cluster FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_run_snapshots
    ADD CONSTRAINT storage_run_snapshot_job FOREIGN KEY (run_id) REFERENCES public.storage_cluster_runs(id);

ALTER TABLE ONLY public.storages
    ADD CONSTRAINT storages_cluster_id_fkey FOREIGN KEY (cluster_id) REFERENCES public.storage_clusters(id);

ALTER TABLE ONLY public.storage_permits
    ADD CONSTRAINT store_permits_store_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.storages
    ADD CONSTRAINT stores_current_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.stream_leases
    ADD CONSTRAINT stream_leases_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.streams
    ADD CONSTRAINT streams_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.streams
    ADD CONSTRAINT streams_owner_task_fkey FOREIGN KEY (owner_task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.streams
    ADD CONSTRAINT streams_publication_id_fkey FOREIGN KEY (publication_id) REFERENCES public.replica_publications(id);

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_lease_node_id_fkey FOREIGN KEY (lease_node_id) REFERENCES public.nodes(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_parent_task_id_fkey FOREIGN KEY (parent_task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_target_node_id_fkey FOREIGN KEY (target_node_id) REFERENCES public.nodes(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.tier_locations
    ADD CONSTRAINT tier_locations_block_key_id_fkey FOREIGN KEY (block_key_id) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.tier_locations
    ADD CONSTRAINT tier_locations_home_storage_fkey FOREIGN KEY (home_storage) REFERENCES public.storages(id);

ALTER TABLE ONLY public.tier_locations
    ADD CONSTRAINT tier_locations_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_id_fkey FOREIGN KEY (id) REFERENCES public.tasks(id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_source_key_fkey FOREIGN KEY (source_key) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_source_storage_fkey FOREIGN KEY (source_storage) REFERENCES public.storages(id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_target_key_fkey FOREIGN KEY (target_key) REFERENCES public.managed_keys(id);

ALTER TABLE ONLY public.tier_moves
    ADD CONSTRAINT tier_moves_target_storage_fkey FOREIGN KEY (target_storage) REFERENCES public.storages(id);

ALTER TABLE ONLY public.tier_scans
    ADD CONSTRAINT tier_scans_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.time_restore_items
    ADD CONSTRAINT time_restore_items_plan_id_fkey FOREIGN KEY (plan_id) REFERENCES public.time_restore_plans(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.time_restore_items
    ADD CONSTRAINT time_restore_items_source_stream_fkey FOREIGN KEY (source_stream) REFERENCES public.streams(id);

ALTER TABLE ONLY public.time_restore_plans
    ADD CONSTRAINT time_restore_plans_source_bucket_fkey FOREIGN KEY (source_bucket) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.time_restore_plans
    ADD CONSTRAINT time_restore_plans_target_bucket_fkey FOREIGN KEY (target_bucket) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.time_retained_streams
    ADD CONSTRAINT time_retained_streams_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.time_retained_streams
    ADD CONSTRAINT time_retained_streams_stream_id_fkey FOREIGN KEY (stream_id) REFERENCES public.streams(id);

ALTER TABLE ONLY public.token_external_grants
    ADD CONSTRAINT token_external_grants_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.external_buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.token_external_grants
    ADD CONSTRAINT token_external_grants_token_id_fkey FOREIGN KEY (token_id) REFERENCES public.api_tokens(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.token_bucket_grants
    ADD CONSTRAINT token_grants_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.token_bucket_grants
    ADD CONSTRAINT token_grants_token_id_fkey FOREIGN KEY (token_id) REFERENCES public.api_tokens(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_changes
    ADD CONSTRAINT transfer_changes_source_version_fkey FOREIGN KEY (source_version) REFERENCES public.streams(id);

ALTER TABLE ONLY public.transfer_changes
    ADD CONSTRAINT transfer_changes_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.transfer_subscriptions(task_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_connections
    ADD CONSTRAINT transfer_connections_external_id_fkey FOREIGN KEY (external_id) REFERENCES public.external_buckets(id);

ALTER TABLE ONLY public.transfer_connections
    ADD CONSTRAINT transfer_connections_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.transfer_runs(task_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_external_items
    ADD CONSTRAINT transfer_external_items_item_id_fkey FOREIGN KEY (item_id) REFERENCES public.transfer_items(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_external_parts
    ADD CONSTRAINT transfer_external_parts_item_id_fkey FOREIGN KEY (item_id) REFERENCES public.transfer_external_items(item_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_imports
    ADD CONSTRAINT transfer_imports_item_id_fkey FOREIGN KEY (item_id) REFERENCES public.transfer_items(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_imports
    ADD CONSTRAINT transfer_imports_part_stream_fkey FOREIGN KEY (part_stream) REFERENCES public.streams(id);

ALTER TABLE ONLY public.transfer_items
    ADD CONSTRAINT transfer_items_candidate_fkey FOREIGN KEY (candidate) REFERENCES public.streams(id);

ALTER TABLE ONLY public.transfer_items
    ADD CONSTRAINT transfer_items_source_pin_fkey FOREIGN KEY (source_pin) REFERENCES public.streams(id);

ALTER TABLE ONLY public.transfer_items
    ADD CONSTRAINT transfer_items_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.transfer_runs(task_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_members
    ADD CONSTRAINT transfer_members_source_chunk_fkey FOREIGN KEY (source_chunk) REFERENCES public.chunks(id);

ALTER TABLE ONLY public.transfer_members
    ADD CONSTRAINT transfer_members_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.transfer_runs(task_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_members
    ADD CONSTRAINT transfer_members_unit_id_fkey FOREIGN KEY (unit_id) REFERENCES public.transfer_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_parts
    ADD CONSTRAINT transfer_parts_unit_id_fkey FOREIGN KEY (unit_id) REFERENCES public.transfer_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_runs
    ADD CONSTRAINT transfer_runs_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_candidate_fkey FOREIGN KEY (candidate) REFERENCES public.streams(id);

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_source_encoding_fkey FOREIGN KEY (source_encoding) REFERENCES public.chunk_encodings(encoding_id);

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_source_pack_fkey FOREIGN KEY (source_pack) REFERENCES public.packs(id);

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_source_raw_fkey FOREIGN KEY (source_raw) REFERENCES public.raw_sources(id);

ALTER TABLE ONLY public.transfer_sources
    ADD CONSTRAINT transfer_sources_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.transfer_runs(task_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_spans
    ADD CONSTRAINT transfer_spans_unit_id_fkey FOREIGN KEY (unit_id) REFERENCES public.transfer_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.transfer_subscriptions
    ADD CONSTRAINT transfer_subscriptions_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.transfer_subscriptions
    ADD CONSTRAINT transfer_subscriptions_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.transfer_runs(task_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.upload_staging
    ADD CONSTRAINT upload_staging_storage_id_fkey FOREIGN KEY (storage_id) REFERENCES public.storages(id);

ALTER TABLE ONLY public.upload_staging
    ADD CONSTRAINT upload_staging_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.uploads
    ADD CONSTRAINT uploads_bucket_id_fkey FOREIGN KEY (bucket_id) REFERENCES public.buckets(id);

ALTER TABLE ONLY public.uploads
    ADD CONSTRAINT uploads_output_stream_fkey FOREIGN KEY (output_stream) REFERENCES public.streams(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.uploads
    ADD CONSTRAINT uploads_raw_source_id_fkey FOREIGN KEY (raw_source_id) REFERENCES public.raw_sources(id);

ALTER TABLE ONLY public.uploads
    ADD CONSTRAINT uploads_staging_storage_fkey FOREIGN KEY (staging_storage_id) REFERENCES public.storages(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.web_uploads
    ADD CONSTRAINT web_uploads_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.uploads(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.web_uploads
    ADD CONSTRAINT web_uploads_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.web_users(id) ON DELETE SET NULL;
