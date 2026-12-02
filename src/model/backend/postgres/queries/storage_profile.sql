SELECT
    storage_id, revision, cdc_enabled, deduplication_enabled, write_processing,
    CASE WHEN (SELECT deployment_mode FROM mokyu_meta WHERE singleton) = 'single'
         THEN write_durability END AS write_durability,
    write_flush_interval, write_backlog_max_age, background_scheduling, public_cache_validation,
    cors_cache_enabled, public_cache_refresh_interval, public_cache_max_age,
    read_source_validation, source_validation_max_age, read_integrity, file_delivery,
    file_delivery_prefix, http_compression_enabled, connect_timeout, request_timeout, max_retries,
    retry_timeout, relay_region, priority_aging, min_storage_duration, unreferenced_grace,
    deleted_chunk_retention, upload_retention, multipart_idle_timeout, min_free_space,
    cache_enabled, cache_soft_limit, cache_entries, upload_cache, upload_cache_size,
    upload_cache_overflow, compression_enabled, compression_strategy, compression_level,
    compression_sample_level, compression_min_savings_percent, compression_min_savings_bytes,
    pack_enabled, pack_max_size, pack_upload_flush_timeout, pack_interval, pack_reclaim_interval,
    pack_repack_cooldown, pack_reclaim_min_savings_bytes, pack_concurrency, integrity_concurrency,
    integrity_rps, integrity_bandwidth, integrity_batch_timeout, read_concurrency,
    upload_concurrency, control_concurrency, pack_byte_budget, integrity_byte_budget,
    maintenance_concurrency, maintenance_byte_budget, migration_concurrency, migration_byte_budget
FROM storage_profiles
WHERE storage_id = $1
