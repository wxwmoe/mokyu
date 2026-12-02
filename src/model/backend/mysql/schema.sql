-- Generated from the complete mysql migration chain through 20261202104800.
-- Do not edit directly. The initializer owns deployment metadata and migration history.

SET @mokyu_schema_foreign_keys=@@foreign_key_checks;
SET foreign_key_checks=0;

CREATE TABLE `access_state` (
  `id` tinyint unsigned NOT NULL,
  `coverage_since` datetime(6) DEFAULT NULL,
  `flushed_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`id`),
  CONSTRAINT `access_state_singleton` CHECK ((`id` = 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `api_tokens` (
  `id` binary(16) NOT NULL,
  `user_id` binary(16) NOT NULL,
  `label` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `token_hash` binary(32) NOT NULL,
  `prefix` varchar(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `system_access` tinyint(1) NOT NULL DEFAULT '0',
  `auth_revision` bigint NOT NULL,
  `authorization_revision` bigint NOT NULL DEFAULT '0',
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `expires_at` datetime(6) DEFAULT NULL,
  `last_used_at` datetime(6) DEFAULT NULL,
  `revoked_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `token_hash` (`token_hash`),
  KEY `api_tokens_user` (`user_id`),
  CONSTRAINT `api_tokens_user` FOREIGN KEY (`user_id`) REFERENCES `web_users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `api_tokens_label` CHECK ((length(`label`) between 1 and 128))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `audit_events` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `finished_at` datetime(6) DEFAULT NULL,
  `actor_id` binary(16) DEFAULT NULL,
  `actor_label` varchar(64) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `token_id` binary(16) DEFAULT NULL,
  `source` varchar(5) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `action` varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `target` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT (_utf8mb4''),
  `project_id` binary(16) DEFAULT NULL,
  `bucket_id` binary(16) DEFAULT NULL,
  `outcome` varchar(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'unknown',
  `request_id` varchar(128) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `http_status` int DEFAULT NULL,
  `detail` json NOT NULL DEFAULT (json_object()),
  PRIMARY KEY (`id`),
  KEY `audit_actor` (`actor_id`,`id`),
  KEY `audit_security` (`actor_id`,`action`,`outcome`,`created_at`),
  KEY `audit_created` (`created_at`,`id`),
  CONSTRAINT `audit_outcome` CHECK ((`outcome` in (_ascii'unknown',_ascii'succeeded',_ascii'failed',_ascii'partial'))),
  CONSTRAINT `audit_source` CHECK ((`source` in (_utf8mb4'web',_utf8mb4'token',_utf8mb4'cli',_utf8mb4's3')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `bucket_change_gates` (
  `bucket_id` binary(16) NOT NULL,
  `subscribers` int NOT NULL DEFAULT '0',
  `managed` int NOT NULL DEFAULT '0',
  `required_targets` int NOT NULL DEFAULT '0',
  `journal_mode` smallint NOT NULL DEFAULT '0',
  PRIMARY KEY (`bucket_id`),
  CONSTRAINT `bucket_change_gates_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `bucket_change_gates_chk_1` CHECK ((`subscribers` >= 0)),
  CONSTRAINT `bucket_change_gates_chk_2` CHECK ((`managed` >= 0)),
  CONSTRAINT `bucket_change_gates_chk_3` CHECK ((`required_targets` >= 0)),
  CONSTRAINT `bucket_change_gates_chk_4` CHECK ((`journal_mode` in (0,1,2)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `bucket_domains` (
  `host` varchar(253) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  PRIMARY KEY (`host`),
  KEY `bucket_domains_bucket` (`bucket_id`),
  CONSTRAINT `bucket_domains_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `bucket_mirroring` (
  `bucket_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT '0',
  `config_encrypted` mediumblob NOT NULL,
  `authority` json DEFAULT NULL,
  PRIMARY KEY (`bucket_id`),
  CONSTRAINT `bucket_mirroring_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `bucket_mirroring_chk_1` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `bucket_tiering` (
  `bucket_id` binary(16) NOT NULL,
  `hot_storage` binary(16) NOT NULL,
  `cold_storage` binary(16) NOT NULL,
  `cold_domain` binary(32) NOT NULL,
  `cold_space` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `policy` json NOT NULL,
  `revision` bigint NOT NULL,
  `state` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `observed_since` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`bucket_id`),
  KEY `bucket_tiering_cold` (`cold_storage`,`bucket_id`),
  KEY `bucket_tiering_hot` (`hot_storage`,`bucket_id`),
  CONSTRAINT `bucket_tiering_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `bucket_tiering_ibfk_2` FOREIGN KEY (`hot_storage`) REFERENCES `storages` (`id`),
  CONSTRAINT `bucket_tiering_ibfk_3` FOREIGN KEY (`cold_storage`) REFERENCES `storages` (`id`),
  CONSTRAINT `bucket_tiering_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `bucket_tiering_chk_2` CHECK ((`state` in (_utf8mb4'active',_utf8mb4'paused',_utf8mb4'draining'))),
  CONSTRAINT `bucket_tiering_chk_3` CHECK ((`hot_storage` <> `cold_storage`))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `bucket_time_windows` (
  `bucket_id` binary(16) NOT NULL,
  `seconds` bigint NOT NULL,
  `gaps` text COLLATE utf8mb4_bin NOT NULL,
  `floor_us` bigint NOT NULL,
  `last_us` bigint NOT NULL,
  `seq` bigint NOT NULL,
  PRIMARY KEY (`bucket_id`),
  CONSTRAINT `bucket_time_windows_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `bucket_time_windows_chk_1` CHECK ((`seconds` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `buckets` (
  `id` binary(16) NOT NULL,
  `name` varchar(63) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `state` varchar(7) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'active',
  `cors` json NOT NULL DEFAULT (json_array()),
  `website_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `index_document` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT (_utf8mb4'index.html'),
  `error_document` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT (_utf8mb4'404.html'),
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `project_id` binary(16) NOT NULL,
  `settings_revision` bigint NOT NULL DEFAULT '0',
  `uploads_paused` tinyint(1) NOT NULL DEFAULT '0',
  `public_base_url` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT (_utf8mb4''),
  `storage_id` binary(16) NOT NULL,
  `image_revision` bigint NOT NULL DEFAULT '0',
  `image_families` bigint NOT NULL DEFAULT '0',
  `image_policy` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `image_import_token` varchar(64) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ DEFAULT NULL,
  `version_mode` smallint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `name` (`name`),
  UNIQUE KEY `buckets_id_project` (`id`,`project_id`),
  KEY `buckets_project` (`project_id`),
  KEY `buckets_storage` (`storage_id`),
  CONSTRAINT `buckets_project` FOREIGN KEY (`project_id`) REFERENCES `projects` (`id`),
  CONSTRAINT `buckets_storage` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `buckets_chk_1` CHECK ((`version_mode` in (0,1,2))),
  CONSTRAINT `buckets_state` CHECK ((`state` in (_ascii'active',_ascii'purging')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `cache_pins` (
  `chunk_id` bigint NOT NULL,
  `pin_type` varchar(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `owner_id` bigint NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`chunk_id`,`pin_type`,`owner_id`),
  KEY `cache_pins_owner` (`owner_id`,`chunk_id`),
  CONSTRAINT `cache_pins_chunk` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`),
  CONSTRAINT `cache_pins_type` CHECK ((`pin_type` in (_ascii'upload',_ascii'pack')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `chunk_access_stats` (
  `chunk_id` bigint NOT NULL,
  `read_count` bigint NOT NULL DEFAULT '0',
  `range_read_count` bigint NOT NULL DEFAULT '0',
  `read_bytes` bigint NOT NULL DEFAULT '0',
  `last_read_at` datetime(6) NOT NULL,
  PRIMARY KEY (`chunk_id`),
  CONSTRAINT `chunk_access_stats_chunk` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`) ON DELETE CASCADE,
  CONSTRAINT `chunk_access_stats_counts` CHECK (((`read_count` >= 0) and (`range_read_count` >= 0) and (`read_bytes` >= 0)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `chunk_access_windows` (
  `chunk_id` bigint NOT NULL,
  `window_start` datetime(6) NOT NULL,
  `read_count` bigint NOT NULL DEFAULT '0',
  `range_read_count` bigint NOT NULL DEFAULT '0',
  `read_bytes` bigint NOT NULL DEFAULT '0',
  `range_origin_reads` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`chunk_id`,`window_start`),
  KEY `chunk_access_expiry` (`window_start`),
  CONSTRAINT `chunk_access_source` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `chunk_encodings` (
  `encoding_id` bigint NOT NULL AUTO_INCREMENT,
  `chunk_id` bigint NOT NULL,
  `location_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `standalone_size` int DEFAULT NULL,
  `standalone_compressed` tinyint(1) NOT NULL DEFAULT '0',
  `nonce` varbinary(12) DEFAULT NULL,
  `state` varchar(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `owner_task` binary(16) DEFAULT NULL,
  `encryption_algorithm` varchar(17) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `block_key_id` binary(16) DEFAULT NULL,
  `encoding_fingerprint` binary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `unreferenced_at` datetime(6) DEFAULT NULL,
  `deleted_at` datetime(6) DEFAULT NULL,
  `stored_at` datetime(6) DEFAULT NULL,
  `ready_chunk` bigint GENERATED ALWAYS AS (if((`state` = _ascii'ready'),`chunk_id`,NULL)) VIRTUAL,
  `quarantined_at` datetime(6) DEFAULT NULL,
  `quarantine_code` varchar(32) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `quarantine_revision` bigint NOT NULL DEFAULT '0',
  `owner_stream` bigint DEFAULT NULL,
  `recovery_pending` tinyint(1) NOT NULL DEFAULT '0',
  `nonce_id` bigint DEFAULT NULL,
  `sync_pending` tinyint(1) NOT NULL DEFAULT '0',
  `boot_id` binary(16) DEFAULT NULL,
  `gc_retry_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`encoding_id`),
  UNIQUE KEY `location_id` (`location_id`),
  UNIQUE KEY `encodings_ready` (`ready_chunk`),
  KEY `encodings_chunk` (`storage_id`,`chunk_id`),
  KEY `encodings_owner` (`owner_task`),
  KEY `encodings_key` (`block_key_id`),
  KEY `encodings_chunk_id` (`chunk_id`),
  KEY `encodings_gc` (`state`,`unreferenced_at`,`encoding_id`),
  KEY `encodings_quarantined` (`storage_id`,`quarantined_at`,`encoding_id`),
  KEY `encodings_recovery` (`recovery_pending`,`storage_id`,`unreferenced_at`,`encoding_id`),
  KEY `encodings_owner_stream` (`owner_stream`),
  KEY `encodings_sync` (`sync_pending`,`state`,`quarantined_at`,`chunk_id`),
  CONSTRAINT `encodings_chunk` FOREIGN KEY (`storage_id`, `chunk_id`) REFERENCES `chunks` (`storage_id`, `id`) ON DELETE CASCADE,
  CONSTRAINT `encodings_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `encodings_owner` FOREIGN KEY (`owner_task`) REFERENCES `tasks` (`id`) ON DELETE SET NULL,
  CONSTRAINT `encodings_owner_stream` FOREIGN KEY (`owner_stream`) REFERENCES `streams` (`id`) ON DELETE RESTRICT,
  CONSTRAINT `chunk_encodings_nonce_id` CHECK ((((`encryption_algorithm` = _ascii'none') and (`nonce_id` is null) and (`nonce` is null) and (`block_key_id` is null)) or ((`encryption_algorithm` <> _ascii'none') and (`block_key_id` is not null) and (((`nonce` is null) and (`nonce_id` is null) and (`state` <> _ascii'ready')) or ((`nonce` is not null) and (`nonce_id` is not null) and (`nonce_id` > 0)))))),
  CONSTRAINT `encoding_memory_sync` CHECK (((`boot_id` is null) or (0 <> `sync_pending`))),
  CONSTRAINT `encodings_algorithm` CHECK ((`encryption_algorithm` in (_ascii'none',_ascii'aes-256-gcm',_ascii'chacha20-poly1305'))),
  CONSTRAINT `encodings_encryption` CHECK ((((`encryption_algorithm` = _ascii'none') and (`block_key_id` is null)) or ((`encryption_algorithm` <> _ascii'none') and (`block_key_id` is not null)))),
  CONSTRAINT `encodings_nonce` CHECK (((`nonce` is null) or (length(`nonce`) = 12))),
  CONSTRAINT `encodings_quarantine` CHECK (((`quarantined_at` is null) = (`quarantine_code` is null))),
  CONSTRAINT `encodings_quarantine_revision` CHECK ((`quarantine_revision` >= 0)),
  CONSTRAINT `encodings_size` CHECK (((`standalone_size` is null) or (`standalone_size` between 1 and 4194320))),
  CONSTRAINT `encodings_state` CHECK ((`state` in (_ascii'uploading',_ascii'ready',_ascii'retired',_ascii'deleting',_ascii'deleted')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `chunks` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `storage_id` binary(16) NOT NULL,
  `owner_stream` bigint DEFAULT NULL,
  `hash` binary(32) NOT NULL,
  `raw_size` int NOT NULL,
  `standalone_size` int DEFAULT NULL,
  `encryption_algorithm` varchar(17) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `block_key_id` binary(16) DEFAULT NULL,
  `standalone_compressed` tinyint(1) NOT NULL DEFAULT '0',
  `nonce` varbinary(12) DEFAULT NULL,
  `format` int NOT NULL DEFAULT '2',
  `state` varchar(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `current_encoding_id` bigint NOT NULL DEFAULT '0',
  `pack_id` bigint DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `unreferenced_at` datetime(6) DEFAULT NULL,
  `deleted_at` datetime(6) DEFAULT NULL,
  `reference_changed_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `split_at` datetime(6) DEFAULT NULL,
  `range_split_at` datetime(6) DEFAULT NULL,
  `repack_after` datetime(6) DEFAULT NULL,
  `active_hash` binary(32) GENERATED ALWAYS AS (if((`state` in (_ascii'preparing',_ascii'uploading',_ascii'ready')),`hash`,NULL)) VIRTUAL,
  `uuid` binary(16) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `chunks_storage_id` (`storage_id`,`id`),
  UNIQUE KEY `chunks_dedup` (`storage_id`,`active_hash`,`raw_size`),
  KEY `chunks_key` (`block_key_id`),
  KEY `chunks_pack` (`storage_id`,`pack_id`),
  KEY `chunks_gc` (`storage_id`,`state`,`unreferenced_at`,`id`),
  KEY `chunks_deleted` (`state`,`deleted_at`,`id`),
  KEY `chunks_pack_id` (`pack_id`),
  KEY `chunks_repack` (`repack_after`,`id`),
  KEY `chunks_owner` (`owner_stream`),
  CONSTRAINT `chunks_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `chunks_owner` FOREIGN KEY (`owner_stream`) REFERENCES `streams` (`id`) ON DELETE SET NULL,
  CONSTRAINT `chunks_pack` FOREIGN KEY (`storage_id`, `pack_id`) REFERENCES `packs` (`storage_id`, `id`),
  CONSTRAINT `chunks_storage` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `chunks_algorithm` CHECK ((`encryption_algorithm` in (_ascii'none',_ascii'aes-256-gcm',_ascii'chacha20-poly1305'))),
  CONSTRAINT `chunks_encoding` CHECK (((`current_encoding_id` > 0) or (`state` = _ascii'preparing'))),
  CONSTRAINT `chunks_encryption` CHECK ((((`encryption_algorithm` = _ascii'none') and (`block_key_id` is null)) or ((`encryption_algorithm` <> _ascii'none') and (`block_key_id` is not null)))),
  CONSTRAINT `chunks_format_v2` CHECK ((`format` = 2)),
  CONSTRAINT `chunks_raw_size` CHECK ((`raw_size` between 1 and 4194304)),
  CONSTRAINT `chunks_state` CHECK ((`state` in (_ascii'preparing',_ascii'uploading',_ascii'ready',_ascii'failed',_ascii'deleting',_ascii'deleted'))),
  CONSTRAINT `chunks_stored_size` CHECK (((`standalone_size` is null) or (`standalone_size` between 1 and 4194320)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `cluster_runtime_samples` (
  `captured_at` datetime(6) NOT NULL,
  `sample` json NOT NULL,
  PRIMARY KEY (`captured_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `extents` (
  `stream_id` bigint NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `length` int NOT NULL,
  `chunk_id` bigint DEFAULT NULL,
  `fragment_id` bigint DEFAULT NULL,
  `source_offset` int NOT NULL DEFAULT '0',
  PRIMARY KEY (`stream_id`,`offset_bytes`),
  KEY `extents_chunk` (`chunk_id`),
  KEY `extents_fragment` (`fragment_id`),
  CONSTRAINT `extents_chunk` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`),
  CONSTRAINT `extents_fragment` FOREIGN KEY (`fragment_id`) REFERENCES `fragments` (`id`),
  CONSTRAINT `extents_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE,
  CONSTRAINT `extents_length` CHECK ((`length` between 1 and 4194304)),
  CONSTRAINT `extents_offset` CHECK ((`offset_bytes` >= 0)),
  CONSTRAINT `extents_source` CHECK (((`chunk_id` is null) <> (`fragment_id` is null))),
  CONSTRAINT `extents_source_offset` CHECK (((`source_offset` >= 0) and ((`source_offset` + `length`) <= 4194304)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `external_buckets` (
  `id` binary(16) NOT NULL,
  `project_id` binary(16) NOT NULL,
  `name` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `connection` json NOT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `access_encrypted` blob NOT NULL,
  `secret_encrypted` blob NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT '1',
  `created_at` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `external_buckets_name` (`project_id`,`name`),
  UNIQUE KEY `external_buckets_project_id` (`id`,`project_id`),
  CONSTRAINT `external_buckets_project` FOREIGN KEY (`project_id`) REFERENCES `projects` (`id`),
  CONSTRAINT `external_buckets_connection` CHECK ((json_type(`connection`) = _utf8mb4'OBJECT')),
  CONSTRAINT `external_buckets_name_size` CHECK ((length(`name`) between 1 and 128)),
  CONSTRAINT `external_buckets_revision` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `external_tests` (
  `id` binary(16) NOT NULL,
  `external_id` binary(16) DEFAULT NULL,
  `revision` bigint NOT NULL,
  `connection_encrypted` mediumblob,
  `node_id` binary(16) DEFAULT NULL,
  `attempts` int NOT NULL DEFAULT '0',
  `report` json NOT NULL DEFAULT (json_object()),
  `cleanup_required` tinyint(1) NOT NULL DEFAULT '1',
  `created_at` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  KEY `external_tests_bucket` (`external_id`,`created_at` DESC,`id` DESC),
  CONSTRAINT `external_tests_bucket_fk` FOREIGN KEY (`external_id`) REFERENCES `external_buckets` (`id`) ON DELETE SET NULL,
  CONSTRAINT `external_tests_task` FOREIGN KEY (`id`) REFERENCES `tasks` (`id`) ON DELETE CASCADE,
  CONSTRAINT `external_tests_attempts` CHECK ((`attempts` >= 0)),
  CONSTRAINT `external_tests_report` CHECK ((json_type(`report`) = _utf8mb4'OBJECT')),
  CONSTRAINT `external_tests_revision` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `fragments` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `location_id` binary(16) NOT NULL,
  `owner_stream` bigint DEFAULT NULL,
  `sealed` tinyint(1) NOT NULL DEFAULT '0',
  `size` int NOT NULL,
  `hash` binary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `file_id` binary(16) DEFAULT NULL,
  `file_offset` bigint DEFAULT NULL,
  `staging_storage_id` binary(16) DEFAULT NULL,
  `staging_object_key` varchar(256) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `fragments_location` (`location_id`),
  KEY `fragments_cleanup` (`created_at`,`id`),
  KEY `fragments_file` (`file_id`,`file_offset`),
  KEY `fragments_stream` (`owner_stream`),
  KEY `fragments_staging` (`staging_storage_id`,`staging_object_key`),
  CONSTRAINT `fragments_ibfk_1` FOREIGN KEY (`file_id`) REFERENCES `multipart_files` (`id`),
  CONSTRAINT `fragments_stream` FOREIGN KEY (`owner_stream`) REFERENCES `streams` (`id`) ON DELETE SET NULL,
  CONSTRAINT `fragments_chk_1` CHECK ((((`file_id` is null) = (`file_offset` is null)) and ((`file_offset` is null) or (`file_offset` >= 0)))),
  CONSTRAINT `fragments_size` CHECK ((`size` between 1 and 4194304))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `image_styles` (
  `bucket_id` binary(16) NOT NULL,
  `name` varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `enabled` tinyint(1) NOT NULL,
  `body` text COLLATE utf8mb4_bin NOT NULL,
  PRIMARY KEY (`bucket_id`,`name`),
  CONSTRAINT `image_styles_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `integrity_issues` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `task_id` binary(16) NOT NULL,
  `subject` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `code` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `chunk_id` bigint DEFAULT NULL,
  `location_id` binary(16) DEFAULT NULL,
  `stream_id` bigint DEFAULT NULL,
  `bucket_id` binary(16) DEFAULT NULL,
  `object_key` varbinary(1024) DEFAULT NULL,
  `detail` json NOT NULL DEFAULT (json_object()),
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `integrity_issues_subject` (`task_id`,`subject`,`code`),
  KEY `integrity_issues_page` (`task_id`,`id`),
  KEY `integrity_issues_code` (`task_id`,`code`,`id`),
  CONSTRAINT `integrity_issues_task` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `integrity_packs` (
  `task_id` binary(16) NOT NULL,
  `pack_id` bigint NOT NULL,
  `error_code` varchar(64) COLLATE utf8mb4_bin DEFAULT NULL,
  PRIMARY KEY (`task_id`,`pack_id`),
  KEY `integrity_packs_pack` (`pack_id`),
  CONSTRAINT `integrity_packs_pack` FOREIGN KEY (`pack_id`) REFERENCES `packs` (`id`) ON DELETE CASCADE,
  CONSTRAINT `integrity_packs_task` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_buckets` (
  `bucket_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `bucket_name` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `generation` bigint NOT NULL DEFAULT '1',
  `last_seq` bigint NOT NULL DEFAULT '0',
  `published_seq` bigint NOT NULL DEFAULT '0',
  `scanning` tinyint(1) NOT NULL DEFAULT '1',
  `scan_after` varbinary(1024) DEFAULT NULL,
  `scan_until` varbinary(1024) DEFAULT NULL,
  `dirty` tinyint(1) NOT NULL DEFAULT '0',
  `prepared_generation` bigint NOT NULL DEFAULT '0',
  `prepare_error` varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,
  `flush_seq` bigint NOT NULL DEFAULT '0',
  `confirmed_log_bytes` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`bucket_id`),
  KEY `journal_buckets_storage` (`storage_id`,`bucket_id`),
  KEY `journal_buckets_scan` (`scanning`,`bucket_id`),
  CONSTRAINT `journal_buckets_ibfk_1` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `journal_buckets_chk_1` CHECK ((`generation` > 0)),
  CONSTRAINT `journal_buckets_chk_2` CHECK ((`last_seq` >= 0)),
  CONSTRAINT `journal_buckets_chk_3` CHECK (((`published_seq` >= 0) and (`published_seq` <= `last_seq`))),
  CONSTRAINT `journal_buckets_chk_4` CHECK ((`prepared_generation` >= 0)),
  CONSTRAINT `journal_buckets_chk_5` CHECK ((`flush_seq` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_dictionary` (
  `storage_id` binary(16) NOT NULL,
  `epoch` binary(16) NOT NULL,
  `identity_hash` binary(32) NOT NULL,
  `content_hash` binary(32) NOT NULL,
  `first_file` binary(16) NOT NULL,
  PRIMARY KEY (`storage_id`,`epoch`,`identity_hash`),
  KEY `first_file` (`first_file`),
  CONSTRAINT `journal_dictionary_ibfk_1` FOREIGN KEY (`first_file`) REFERENCES `journal_files` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_drafts` (
  `bucket_id` binary(16) NOT NULL,
  `seq` bigint NOT NULL,
  `page` int NOT NULL,
  `end_offset` bigint NOT NULL,
  `range_count` bigint NOT NULL,
  `range_digest` binary(32) NOT NULL,
  `source_revision` bigint DEFAULT NULL,
  `final_page` tinyint(1) NOT NULL,
  `ready_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `assigned` tinyint(1) NOT NULL DEFAULT '0',
  `encrypted` longblob NOT NULL,
  PRIMARY KEY (`bucket_id`,`seq`,`page`),
  KEY `journal_draft_queue` (`assigned`,`bucket_id`,`seq`,`page`),
  KEY `journal_complete_draft` (`bucket_id`,`seq`,`final_page`),
  CONSTRAINT `journal_drafts_ibfk_1` FOREIGN KEY (`bucket_id`, `seq`) REFERENCES `journal_entries` (`bucket_id`, `seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_entries` (
  `encrypt_frames` tinyint(1) NOT NULL DEFAULT '0',
  `bucket_id` binary(16) NOT NULL,
  `seq` bigint NOT NULL,
  `generation` bigint NOT NULL,
  `operation` varchar(8) COLLATE utf8mb4_bin NOT NULL,
  `object_key` varbinary(1100) DEFAULT NULL,
  `stream_id` bigint DEFAULT NULL,
  `payload_revision` bigint DEFAULT NULL,
  `attributes` json DEFAULT NULL,
  `recorded_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `history_subject` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`bucket_id`,`seq`),
  KEY `journal_entries_stream` (`stream_id`),
  CONSTRAINT `journal_entries_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `journal_buckets` (`bucket_id`),
  CONSTRAINT `journal_entries_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`),
  CONSTRAINT `journal_entries_chk_1` CHECK ((`seq` > 0)),
  CONSTRAINT `journal_entries_chk_2` CHECK ((`generation` > 0)),
  CONSTRAINT `journal_entries_chk_3` CHECK ((`operation` in (_utf8mb4'start',_utf8mb4'ready',_utf8mb4'put',_utf8mb4'delete',_utf8mb4'pause',_utf8mb4'resume',_utf8mb4'drop')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_file_entries` (
  `file_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `seq` bigint NOT NULL,
  `byte_offset` bigint NOT NULL,
  `encoded_bytes` bigint NOT NULL,
  `page` int NOT NULL,
  `final_page` tinyint(1) NOT NULL,
  `part_number` int DEFAULT NULL,
  PRIMARY KEY (`file_id`,`bucket_id`,`seq`,`page`,`byte_offset`),
  KEY `journal_file_entry` (`bucket_id`,`seq`),
  CONSTRAINT `journal_file_entries_ibfk_1` FOREIGN KEY (`file_id`) REFERENCES `journal_files` (`id`),
  CONSTRAINT `journal_file_entries_ibfk_2` FOREIGN KEY (`bucket_id`, `seq`) REFERENCES `journal_entries` (`bucket_id`, `seq`),
  CONSTRAINT `journal_file_entries_chk_1` CHECK ((`byte_offset` >= 0)),
  CONSTRAINT `journal_file_entries_chk_2` CHECK ((`encoded_bytes` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_file_frames` (
  `file_id` binary(16) NOT NULL,
  `byte_offset` bigint NOT NULL,
  `encoded` longblob NOT NULL,
  PRIMARY KEY (`file_id`,`byte_offset`),
  CONSTRAINT `journal_file_frames_ibfk_1` FOREIGN KEY (`file_id`) REFERENCES `journal_files` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_files` (
  `encrypt_frames` tinyint(1) NOT NULL DEFAULT '0',
  `id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `epoch` binary(16) NOT NULL,
  `first_seq` bigint NOT NULL,
  `last_seq` bigint NOT NULL,
  `previous_digest` binary(32) NOT NULL,
  `digest` binary(32) NOT NULL,
  `byte_count` bigint NOT NULL DEFAULT '0',
  `oldest_at` datetime(6) NOT NULL,
  `part_cut` bigint NOT NULL DEFAULT '0',
  `part_since_us` bigint DEFAULT NULL,
  `upload_opened_at` datetime(6) DEFAULT NULL,
  `mode` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `opened_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `upload_id` varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,
  `etag` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `object_version` varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,
  `confirmed_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `storage_id` (`storage_id`,`epoch`,`first_seq`),
  KEY `journal_files_state` (`storage_id`,`state`,`first_seq`),
  CONSTRAINT `journal_files_ibfk_1` FOREIGN KEY (`storage_id`) REFERENCES `journal_stores` (`storage_id`),
  CONSTRAINT `journal_files_chk_1` CHECK ((`first_seq` > 0)),
  CONSTRAINT `journal_files_chk_2` CHECK ((`byte_count` >= 0)),
  CONSTRAINT `journal_files_chk_3` CHECK ((`part_cut` >= 0)),
  CONSTRAINT `journal_files_chk_4` CHECK ((`mode` in (_utf8mb4'put',_utf8mb4'multipart'))),
  CONSTRAINT `journal_files_chk_5` CHECK ((`state` in (_utf8mb4'open',_utf8mb4'sealed',_utf8mb4'published',_utf8mb4'gc',_utf8mb4'gone')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_holds` (
  `bucket_id` binary(16) NOT NULL,
  `seq` bigint NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `unit` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `address` binary(16) NOT NULL,
  `block_key` binary(16) DEFAULT NULL,
  PRIMARY KEY (`bucket_id`,`seq`,`storage_id`,`unit`,`address`),
  KEY `journal_held_address` (`storage_id`,`unit`,`address`),
  KEY `journal_held_identity` (`address`,`unit`),
  KEY `journal_held_key` (`block_key`),
  CONSTRAINT `journal_holds_ibfk_1` FOREIGN KEY (`bucket_id`, `seq`) REFERENCES `journal_entries` (`bucket_id`, `seq`),
  CONSTRAINT `journal_holds_ibfk_2` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `journal_holds_ibfk_3` FOREIGN KEY (`block_key`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `journal_holds_chk_1` CHECK ((`unit` in (_utf8mb4'chunk',_utf8mb4'pack',_utf8mb4'raw',_utf8mb4'fragment')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_parts` (
  `file_id` binary(16) NOT NULL,
  `number` int NOT NULL,
  `byte_offset` bigint NOT NULL,
  `byte_count` bigint NOT NULL,
  `digest` binary(32) NOT NULL,
  `etag` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  PRIMARY KEY (`file_id`,`number`),
  CONSTRAINT `journal_parts_ibfk_1` FOREIGN KEY (`file_id`) REFERENCES `journal_files` (`id`),
  CONSTRAINT `journal_parts_chk_1` CHECK ((`number` between 1 and 10000)),
  CONSTRAINT `journal_parts_chk_2` CHECK ((`byte_offset` >= 0)),
  CONSTRAINT `journal_parts_chk_3` CHECK ((`byte_count` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_recoveries` (
  `id` binary(16) NOT NULL,
  `state` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `source` longblob NOT NULL,
  `selection` json DEFAULT NULL,
  `progress` json NOT NULL,
  `error_detail` varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `source_storage` binary(16) NOT NULL,
  `target_storage` binary(16) DEFAULT NULL,
  `lease_token` binary(16) DEFAULT NULL,
  `lease_until` datetime(6) DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  KEY `journal_recoveries_work` (`state`,`created_at`),
  KEY `journal_recoveries_source` (`source_storage`,`state`),
  CONSTRAINT `journal_recoveries_chk_1` CHECK ((`state` in (_utf8mb4'locked',_utf8mb4'preview',_utf8mb4'queued',_utf8mb4'verifying',_utf8mb4'importing',_utf8mb4'claiming',_utf8mb4'completed',_utf8mb4'failed',_utf8mb4'cancelled'))),
  CONSTRAINT `journal_recoveries_chk_2` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_restore_buckets` (
  `job` binary(16) NOT NULL,
  `source_bucket` binary(16) NOT NULL,
  `target_bucket` binary(16) NOT NULL,
  `target_name` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `generation` bigint NOT NULL,
  `watermark` bigint NOT NULL,
  `state` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `next_key` varbinary(1100) DEFAULT NULL,
  `restored_objects` bigint NOT NULL DEFAULT '0',
  `restored_bytes` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`job`,`source_bucket`),
  UNIQUE KEY `target_bucket` (`target_bucket`),
  CONSTRAINT `journal_restore_buckets_ibfk_1` FOREIGN KEY (`job`) REFERENCES `journal_recoveries` (`id`),
  CONSTRAINT `journal_restore_buckets_chk_1` CHECK ((`state` in (_utf8mb4'planned',_utf8mb4'building',_utf8mb4'published')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_restore_items` (
  `job` binary(16) NOT NULL,
  `source_bucket` binary(16) NOT NULL,
  `object_key` varbinary(1100) NOT NULL,
  `size` bigint NOT NULL,
  `etag` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `metadata` json NOT NULL,
  `checksums` json NOT NULL,
  `payload` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `modified_us` bigint NOT NULL,
  `content_type` text COLLATE utf8mb4_bin NOT NULL,
  `category` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `stage_key` varbinary(64) DEFAULT NULL,
  `logical_key` varbinary(1100) DEFAULT NULL,
  `history_id` varchar(32) COLLATE utf8mb4_bin DEFAULT NULL,
  `history_seq` bigint DEFAULT NULL,
  `history_time` bigint DEFAULT NULL,
  `history_marker` tinyint(1) NOT NULL DEFAULT '0',
  `origin_stream` binary(16) DEFAULT NULL,
  PRIMARY KEY (`job`,`source_bucket`,`object_key`),
  KEY `restore_item_origin` (`job`,`source_bucket`,`origin_stream`),
  CONSTRAINT `journal_restore_items_ibfk_1` FOREIGN KEY (`job`, `source_bucket`) REFERENCES `journal_restore_buckets` (`job`, `source_bucket`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_restore_materials` (
  `job` binary(16) NOT NULL,
  `identity_hash` binary(32) NOT NULL,
  `unit` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `address` binary(16) NOT NULL,
  `native_id` bigint NOT NULL,
  `content_hash` binary(32) NOT NULL,
  PRIMARY KEY (`job`,`identity_hash`),
  KEY `journal_restore_addresses` (`address`),
  CONSTRAINT `journal_restore_materials_ibfk_1` FOREIGN KEY (`job`) REFERENCES `journal_recoveries` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_restore_orphans` (
  `job` binary(16) NOT NULL,
  `address` binary(16) NOT NULL,
  `file_path` varchar(1024) COLLATE utf8mb4_bin NOT NULL,
  `byte_count` bigint NOT NULL,
  PRIMARY KEY (`job`,`address`),
  CONSTRAINT `journal_restore_orphans_ibfk_1` FOREIGN KEY (`job`) REFERENCES `journal_recoveries` (`id`),
  CONSTRAINT `journal_restore_orphans_chk_1` CHECK ((`byte_count` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_restore_ranges` (
  `job` binary(16) NOT NULL,
  `source_bucket` binary(16) NOT NULL,
  `object_key` varbinary(1100) NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `length` bigint NOT NULL,
  `source_offset` bigint NOT NULL,
  `kind` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `native_id` bigint NOT NULL,
  PRIMARY KEY (`job`,`source_bucket`,`object_key`,`offset_bytes`),
  CONSTRAINT `journal_restore_ranges_ibfk_1` FOREIGN KEY (`job`, `source_bucket`, `object_key`) REFERENCES `journal_restore_items` (`job`, `source_bucket`, `object_key`) ON DELETE CASCADE,
  CONSTRAINT `journal_restore_ranges_chk_1` CHECK ((`kind` in (_utf8mb4'raw',_utf8mb4'chunk',_utf8mb4'fragment')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_restore_scopes` (
  `storage_id` binary(16) NOT NULL,
  `job` binary(16) NOT NULL,
  `protect_unknown` tinyint(1) NOT NULL DEFAULT '1',
  PRIMARY KEY (`storage_id`,`job`),
  KEY `job` (`job`),
  CONSTRAINT `journal_restore_scopes_ibfk_1` FOREIGN KEY (`job`) REFERENCES `journal_recoveries` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_buckets` (
  `snapshot_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `bucket_name` varchar(255) COLLATE utf8mb4_bin NOT NULL,
  `generation` bigint NOT NULL,
  `watermark` bigint NOT NULL,
  `included` tinyint(1) NOT NULL,
  `mode_revision` bigint NOT NULL,
  PRIMARY KEY (`snapshot_id`,`bucket_id`),
  CONSTRAINT `journal_snapshot_buckets_ibfk_1` FOREIGN KEY (`snapshot_id`) REFERENCES `journal_snapshots` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_current` (
  `storage_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1100) NOT NULL,
  `generation` bigint NOT NULL,
  `seq` bigint NOT NULL,
  `deleted` tinyint(1) NOT NULL,
  PRIMARY KEY (`storage_id`,`bucket_id`,`object_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_gc` (
  `storage_id` binary(16) NOT NULL,
  `object_id` binary(16) NOT NULL,
  `page_no` bigint NOT NULL,
  `kind` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `file_path` varchar(512) COLLATE utf8mb4_bin NOT NULL,
  `etag` varchar(255) COLLATE utf8mb4_bin NOT NULL,
  `remote_version` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `byte_count` bigint NOT NULL,
  `reclaim_at` datetime(6) NOT NULL,
  PRIMARY KEY (`storage_id`,`object_id`,`kind`,`page_no`),
  KEY `journal_snapshot_gc_due` (`storage_id`,`reclaim_at`),
  CONSTRAINT `journal_snapshot_gc_chk_1` CHECK ((`kind` in (_utf8mb4'segment',_utf8mb4'page',_utf8mb4'manifest',_utf8mb4'checkpoint')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_holds` (
  `bucket_id` binary(16) NOT NULL,
  `seq` bigint NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `unit` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `address` binary(16) NOT NULL,
  `block_key` binary(16) DEFAULT NULL,
  PRIMARY KEY (`bucket_id`,`seq`,`storage_id`,`unit`,`address`),
  KEY `journal_snapshot_hold_address` (`address`,`unit`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_inputs` (
  `bucket_id` binary(16) NOT NULL,
  `seq` bigint NOT NULL,
  `page` int NOT NULL,
  `encrypted` longblob NOT NULL,
  PRIMARY KEY (`bucket_id`,`seq`,`page`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_members` (
  `owner` binary(16) NOT NULL,
  `family` bigint NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `generation` bigint NOT NULL,
  `seq` bigint NOT NULL,
  `object_key` varbinary(1100) NOT NULL,
  `deleted` tinyint(1) NOT NULL,
  `encoded_bytes` bigint NOT NULL,
  PRIMARY KEY (`owner`,`family`,`bucket_id`,`seq`),
  KEY `journal_snapshot_member_key` (`bucket_id`,`object_key`,`seq`),
  CONSTRAINT `journal_snapshot_members_ibfk_1` FOREIGN KEY (`owner`, `family`) REFERENCES `journal_snapshot_pages` (`owner`, `page_no`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_pages` (
  `owner` binary(16) NOT NULL,
  `page_no` bigint NOT NULL,
  `family` bigint NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `description` json NOT NULL,
  `encrypted` longblob,
  `byte_count` bigint NOT NULL,
  `etag` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `remote_version` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `gc_state` varchar(32) COLLATE utf8mb4_bin NOT NULL DEFAULT 'live',
  PRIMARY KEY (`owner`,`page_no`),
  KEY `journal_snapshot_family` (`owner`,`family`),
  CONSTRAINT `journal_snapshot_pages_ibfk_1` FOREIGN KEY (`owner`) REFERENCES `journal_snapshots` (`id`),
  CONSTRAINT `journal_snapshot_pages_chk_1` CHECK ((`gc_state` in (_utf8mb4'live',_utf8mb4'pending',_utf8mb4'gone')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_refs` (
  `snapshot_id` binary(16) NOT NULL,
  `position_no` bigint NOT NULL,
  `owner` binary(16) NOT NULL,
  `page_no` bigint NOT NULL,
  PRIMARY KEY (`snapshot_id`,`position_no`),
  UNIQUE KEY `snapshot_id` (`snapshot_id`,`owner`,`page_no`),
  KEY `journal_snapshot_ref_owner` (`owner`,`page_no`),
  CONSTRAINT `journal_snapshot_refs_ibfk_1` FOREIGN KEY (`owner`, `page_no`) REFERENCES `journal_snapshot_pages` (`owner`, `page_no`),
  CONSTRAINT `journal_snapshot_refs_ibfk_2` FOREIGN KEY (`snapshot_id`) REFERENCES `journal_snapshots` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_usage` (
  `storage_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `page_bytes` bigint NOT NULL,
  `invalid_bytes` bigint NOT NULL,
  PRIMARY KEY (`storage_id`,`bucket_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshot_work` (
  `snapshot_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1100) NOT NULL,
  `generation` bigint NOT NULL,
  `seq` bigint NOT NULL,
  `deleted` tinyint(1) NOT NULL,
  `output_row` tinyint(1) NOT NULL DEFAULT '1',
  PRIMARY KEY (`snapshot_id`,`bucket_id`,`object_key`),
  CONSTRAINT `journal_snapshot_work_ibfk_1` FOREIGN KEY (`snapshot_id`) REFERENCES `journal_snapshots` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_snapshots` (
  `encrypt_frames` tinyint(1) NOT NULL DEFAULT '0',
  `id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `kind` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `state` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `parent` binary(16) DEFAULT NULL,
  `revision` bigint NOT NULL DEFAULT '0',
  `sequence_no` bigint NOT NULL DEFAULT '0',
  `digest` binary(32) DEFAULT NULL,
  `epoch` binary(16) DEFAULT NULL,
  `page_limit` bigint NOT NULL DEFAULT '0',
  `covered_bytes` bigint NOT NULL DEFAULT '0',
  `manifest` longblob,
  `root_index` longblob,
  `manifest_etag` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `manifest_version` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `index_etag` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `checkpoint_etag` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `checkpoint_version` varchar(255) COLLATE utf8mb4_bin DEFAULT NULL,
  `manifest_size` bigint NOT NULL DEFAULT '0',
  `index_size` bigint NOT NULL DEFAULT '0',
  `planned_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `confirmed_at` datetime(6) DEFAULT NULL,
  `gc_after` datetime(6) DEFAULT NULL,
  `lease_token` binary(16) DEFAULT NULL,
  `lease_until` datetime(6) DEFAULT NULL,
  `attempts` bigint NOT NULL DEFAULT '0',
  `retry_after` datetime(6) DEFAULT NULL,
  `error_detail` text COLLATE utf8mb4_bin,
  `checkpoint_body` longblob,
  `checkpoint_size` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `storage_id` (`storage_id`,`id`),
  KEY `journal_snapshot_queue` (`storage_id`,`state`,`planned_at`),
  CONSTRAINT `journal_snapshots_ibfk_1` FOREIGN KEY (`storage_id`) REFERENCES `journal_stores` (`storage_id`),
  CONSTRAINT `journal_snapshots_chk_1` CHECK ((`kind` in (_utf8mb4'append',_utf8mb4'compact',_utf8mb4'new'))),
  CONSTRAINT `journal_snapshots_chk_2` CHECK ((`state` in (_utf8mb4'queued',_utf8mb4'building',_utf8mb4'prepared',_utf8mb4'current',_utf8mb4'retained',_utf8mb4'failed',_utf8mb4'gone')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `journal_stores` (
  `storage_id` binary(16) NOT NULL,
  `policy` json NOT NULL,
  `pending_policy` json DEFAULT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `descriptor` json DEFAULT NULL,
  `marker_installed` tinyint(1) NOT NULL DEFAULT '0',
  `emitted_seq` bigint NOT NULL DEFAULT '0',
  `seal_digest` binary(32) DEFAULT NULL,
  `allocated_seq` bigint NOT NULL DEFAULT '0',
  `allocated_digest` binary(32) DEFAULT NULL,
  `open_file` binary(16) DEFAULT NULL,
  `last_bucket` binary(16) DEFAULT NULL,
  `lease_token` binary(16) DEFAULT NULL,
  `lease_until` datetime(6) DEFAULT NULL,
  `flush_requested` tinyint(1) NOT NULL DEFAULT '0',
  `confirmed_at` datetime(6) DEFAULT NULL,
  `last_error` varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,
  `snapshot_id` binary(16) DEFAULT NULL,
  `snapshot_revision` bigint NOT NULL DEFAULT '0',
  `snapshot_log_bytes` bigint NOT NULL DEFAULT '0',
  `snapshot_auto_due` tinyint(1) NOT NULL DEFAULT '0',
  `snapshot_delete_bytes` bigint NOT NULL DEFAULT '0',
  `snapshot_invalid_bytes` bigint NOT NULL DEFAULT '0',
  `snapshot_token` binary(16) DEFAULT NULL,
  `snapshot_lease_until` datetime(6) DEFAULT NULL,
  `snapshot_gc_error` text COLLATE utf8mb4_bin,
  PRIMARY KEY (`storage_id`),
  CONSTRAINT `journal_stores_ibfk_1` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `journal_stores_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `journal_stores_chk_2` CHECK ((`emitted_seq` >= 0)),
  CONSTRAINT `journal_stores_chk_3` CHECK ((`allocated_seq` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `key_replacements` (
  `id` binary(16) NOT NULL,
  `actor` varchar(160) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `plan` json NOT NULL,
  `result` json DEFAULT NULL,
  `expires_at` timestamp(6) NOT NULL,
  PRIMARY KEY (`id`),
  KEY `key_replacements_expiry` (`expires_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `maintenance_controls` (
  `policy` varchar(7) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `paused` tinyint(1) NOT NULL DEFAULT '0',
  `last_scheduled_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`policy`),
  CONSTRAINT `maintenance_controls_policy` CHECK ((`policy` in (_utf8mb4'pack',_utf8mb4'reuse',_utf8mb4'reclaim',_utf8mb4'repack',_utf8mb4'range',_utf8mb4'gc',_utf8mb4'cleanup')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `maintenance_previews` (
  `id` binary(16) NOT NULL,
  `actor_id` binary(16) NOT NULL,
  `token_id` binary(16) DEFAULT NULL,
  `action` varchar(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `parameters` json NOT NULL,
  `fingerprint` char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `expires_at` datetime(6) NOT NULL DEFAULT ((now(6) + interval 10 minute)),
  `task_id` binary(16) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `maintenance_previews_token` (`token_id`),
  KEY `maintenance_previews_task` (`task_id`),
  KEY `maintenance_previews_owner` (`actor_id`,`token_id`,`action`,`task_id`),
  KEY `maintenance_previews_expiry` (`expires_at`),
  CONSTRAINT `maintenance_previews_actor` FOREIGN KEY (`actor_id`) REFERENCES `web_users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `maintenance_previews_task` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE SET NULL,
  CONSTRAINT `maintenance_previews_token` FOREIGN KEY (`token_id`) REFERENCES `api_tokens` (`id`) ON DELETE CASCADE,
  CONSTRAINT `maintenance_previews_action` CHECK ((`action` in (_utf8mb4'unpack',_utf8mb4'sweep',_utf8mb4'quarantine',_utf8mb4'recheck')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `managed_keys` (
  `id` binary(16) NOT NULL,
  `name` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `purpose` varchar(7) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `key_algorithm` varchar(17) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'raw',
  `secret_encrypted` blob,
  `fingerprint` binary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `revoked_at` datetime(6) DEFAULT NULL,
  `recovery_read_only` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `name` (`name`),
  UNIQUE KEY `managed_keys_fingerprint` (`fingerprint`),
  CONSTRAINT `managed_keys_algorithm` CHECK ((`key_algorithm` in (_ascii'raw',_ascii'aes-256-gcm',_ascii'chacha20-poly1305'))),
  CONSTRAINT `managed_keys_name` CHECK ((length(`name`) between 1 and 128)),
  CONSTRAINT `managed_keys_purpose` CHECK ((`purpose` in (_ascii'access',_ascii'signing',_ascii'block')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `media_operations` (
  `id` binary(16) NOT NULL,
  `user_id` binary(16) NOT NULL,
  `token_id` binary(16) DEFAULT NULL,
  `token_scope` binary(17) GENERATED ALWAYS AS (concat(if((`token_id` is null),0x00,0x01),ifnull(`token_id`,0x00000000000000000000000000000000))) STORED,
  `client_id` binary(16) NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `result` json DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `media_operations_client` (`user_id`,`token_scope`,`client_id`),
  KEY `media_operations_cleanup` (`created_at`,`id`),
  CONSTRAINT `media_operations_user` FOREIGN KEY (`user_id`) REFERENCES `web_users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `member_bucket_grants` (
  `user_id` binary(16) NOT NULL,
  `project_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `actions` smallint unsigned NOT NULL,
  PRIMARY KEY (`user_id`,`bucket_id`),
  KEY `member_grants_member` (`user_id`,`project_id`),
  KEY `member_grants_bucket` (`bucket_id`,`project_id`),
  CONSTRAINT `member_grants_bucket` FOREIGN KEY (`bucket_id`, `project_id`) REFERENCES `buckets` (`id`, `project_id`) ON DELETE CASCADE,
  CONSTRAINT `member_grants_member` FOREIGN KEY (`user_id`, `project_id`) REFERENCES `project_members` (`user_id`, `project_id`) ON DELETE CASCADE,
  CONSTRAINT `member_grants_actions` CHECK ((`actions` between 0 and 2047))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `member_external_grants` (
  `user_id` binary(16) NOT NULL,
  `project_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `actions` smallint unsigned NOT NULL,
  PRIMARY KEY (`user_id`,`bucket_id`),
  KEY `member_external_member` (`user_id`,`project_id`),
  KEY `member_external_bucket` (`bucket_id`,`project_id`),
  CONSTRAINT `member_external_bucket` FOREIGN KEY (`bucket_id`, `project_id`) REFERENCES `external_buckets` (`id`, `project_id`) ON DELETE CASCADE,
  CONSTRAINT `member_external_member` FOREIGN KEY (`user_id`, `project_id`) REFERENCES `project_members` (`user_id`, `project_id`) ON DELETE CASCADE,
  CONSTRAINT `member_external_actions` CHECK ((`actions` <= 31))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `mirroring_keys` (
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `blocked` tinyint(1) NOT NULL DEFAULT '0',
  `task_id` binary(16) DEFAULT NULL,
  `revision` bigint NOT NULL DEFAULT '0',
  `external_id` binary(16) DEFAULT NULL,
  `external_revision` bigint DEFAULT NULL,
  `missing_until` bigint NOT NULL DEFAULT '0',
  `retry_after` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`bucket_id`,`object_key`),
  UNIQUE KEY `mirroring_keys_task_idx` (`task_id`),
  CONSTRAINT `mirroring_keys_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `mirroring_keys_task` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `mokyu_meta` (
  `id` tinyint unsigned NOT NULL,
  `schema_version` bigint NOT NULL,
  `deployment_id` binary(16) NOT NULL,
  `deployment_key_fingerprint` binary(32) DEFAULT NULL,
  `gc_paused` tinyint(1) NOT NULL DEFAULT '0',
  `maintenance` tinyint(1) NOT NULL DEFAULT '0',
  `project_management` tinyint(1) NOT NULL DEFAULT '0',
  `pack_creation_paused` tinyint(1) NOT NULL DEFAULT '0',
  `deployment_mode` varchar(16) COLLATE utf8mb4_bin NOT NULL DEFAULT 'single',
  `deployment_mode_revision` bigint NOT NULL DEFAULT '1',
  `control_epoch` bigint NOT NULL DEFAULT '0',
  `remote_work` tinyint(1) NOT NULL DEFAULT '0',
  `node_directory_revision` bigint NOT NULL DEFAULT '1',
  PRIMARY KEY (`id`),
  CONSTRAINT `mokyu_meta_chk_1` CHECK ((`deployment_mode_revision` > 0)),
  CONSTRAINT `mokyu_meta_chk_2` CHECK ((`control_epoch` >= 0)),
  CONSTRAINT `mokyu_meta_mode` CHECK ((`deployment_mode` in (_utf8mb4'single',_utf8mb4'single_control'))),
  CONSTRAINT `mokyu_meta_singleton` CHECK ((`id` = 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `multipart_carriers` (
  `location_id` binary(16) NOT NULL,
  `upload_id` binary(16) DEFAULT NULL,
  `stream_id` bigint DEFAULT NULL,
  `storage_id` binary(16) NOT NULL,
  `created_at` bigint NOT NULL,
  PRIMARY KEY (`location_id`),
  UNIQUE KEY `upload_id` (`upload_id`,`stream_id`),
  KEY `multipart_carriers_storage` (`storage_id`,`created_at`),
  KEY `multipart_carriers_stream` (`stream_id`),
  CONSTRAINT `multipart_carriers_ibfk_1` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE SET NULL,
  CONSTRAINT `multipart_carriers_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE SET NULL,
  CONSTRAINT `multipart_carriers_ibfk_3` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `multipart_files` (
  `id` binary(16) NOT NULL,
  `upload_id` binary(16) DEFAULT NULL,
  `storage_id` binary(16) NOT NULL,
  `source_id` bigint DEFAULT NULL,
  `reclaim_pending` tinyint(1) NOT NULL DEFAULT '0',
  `state` varchar(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'open',
  `node_id` binary(16) DEFAULT NULL,
  `part_stream` bigint DEFAULT NULL,
  `request_hash` binary(32) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `source_id` (`source_id`),
  UNIQUE KEY `multipart_files_part` (`part_stream`),
  KEY `storage_id` (`storage_id`),
  KEY `multipart_files_upload` (`upload_id`,`state`),
  KEY `multipart_files_reclaim` (`reclaim_pending`,`storage_id`,`id`),
  KEY `multipart_files_node` (`node_id`,`state`,`id`),
  CONSTRAINT `multipart_files_ibfk_1` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE SET NULL,
  CONSTRAINT `multipart_files_ibfk_2` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `multipart_files_source` FOREIGN KEY (`source_id`) REFERENCES `raw_sources` (`id`),
  CONSTRAINT `multipart_files_chk_1` CHECK ((`state` in (_ascii'open',_ascii'sealed',_ascii'deleting')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `multipart_tails` (
  `fragment_id` bigint NOT NULL,
  `upload_id` binary(16) NOT NULL,
  `node_id` binary(16) NOT NULL,
  `created_at` bigint NOT NULL,
  `object_key` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `requested` tinyint(1) NOT NULL DEFAULT '0',
  `token` binary(16) DEFAULT NULL,
  `retry_at` bigint NOT NULL DEFAULT '0',
  `source_error` varchar(32) COLLATE utf8mb4_bin DEFAULT NULL,
  PRIMARY KEY (`fragment_id`),
  UNIQUE KEY `object_key` (`object_key`),
  KEY `multipart_tails_owner` (`node_id`,`requested`,`retry_at`,`created_at`),
  KEY `multipart_tails_upload` (`upload_id`),
  CONSTRAINT `multipart_tails_ibfk_1` FOREIGN KEY (`fragment_id`) REFERENCES `fragments` (`id`) ON DELETE CASCADE,
  CONSTRAINT `multipart_tails_ibfk_2` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE CASCADE,
  CONSTRAINT `multipart_tails_ibfk_3` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `native_part_reads` (
  `token` binary(16) NOT NULL,
  `stream_id` bigint NOT NULL,
  `expires_at` datetime(6) NOT NULL,
  PRIMARY KEY (`token`),
  KEY `native_part_reads_stream` (`stream_id`,`expires_at`),
  KEY `native_part_reads_expiry` (`expires_at`),
  CONSTRAINT `native_part_reads_ibfk_1` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `native_parts` (
  `upload_id` binary(16) NOT NULL,
  `part_number` int NOT NULL,
  `stream_id` bigint NOT NULL,
  `file_id` binary(16) DEFAULT NULL,
  `node_id` binary(16) NOT NULL,
  `size` bigint NOT NULL,
  `remote_etag` text COLLATE utf8mb4_bin,
  `cached` tinyint(1) NOT NULL DEFAULT '0',
  `token` binary(16) DEFAULT NULL,
  `expires_at` datetime(6) DEFAULT NULL,
  `retry_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `error` varchar(128) COLLATE utf8mb4_bin DEFAULT NULL,
  PRIMARY KEY (`upload_id`,`part_number`),
  KEY `native_parts_due` (`node_id`,`retry_at`,`expires_at`),
  CONSTRAINT `native_parts_ibfk_1` FOREIGN KEY (`upload_id`) REFERENCES `native_uploads` (`upload_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `native_uploads` (
  `upload_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `source_location` binary(16) NOT NULL,
  `raw_id` bigint DEFAULT NULL,
  `profile_revision` bigint NOT NULL,
  `upstream` text COLLATE utf8mb4_bin,
  `manifest_hash` varchar(128) COLLATE utf8mb4_bin DEFAULT NULL,
  `token` binary(16) DEFAULT NULL,
  `expires_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`upload_id`),
  UNIQUE KEY `source_location` (`source_location`),
  KEY `raw_id` (`raw_id`),
  CONSTRAINT `native_uploads_ibfk_1` FOREIGN KEY (`raw_id`) REFERENCES `raw_sources` (`id`) ON DELETE SET NULL,
  CONSTRAINT `native_uploads_ibfk_2` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_boots` (
  `node_id` binary(16) NOT NULL,
  `boot_id` binary(16) NOT NULL,
  PRIMARY KEY (`node_id`,`boot_id`),
  CONSTRAINT `node_boots_node_fk` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_completion_parts` (
  `upload_id` binary(16) NOT NULL,
  `ordinal` int NOT NULL,
  `stream_id` bigint NOT NULL,
  `part_number` int NOT NULL,
  `size` bigint NOT NULL,
  `etag` varchar(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `checksums` json NOT NULL,
  PRIMARY KEY (`upload_id`,`ordinal`),
  KEY `node_completion_parts_stream` (`stream_id`),
  CONSTRAINT `node_completion_parts_ibfk_1` FOREIGN KEY (`upload_id`) REFERENCES `node_completions` (`upload_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_completions` (
  `upload_id` binary(16) NOT NULL,
  `manifest_hash` varchar(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `conditions` json NOT NULL,
  `summary` json NOT NULL,
  PRIMARY KEY (`upload_id`),
  CONSTRAINT `node_completions_ibfk_1` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_handoffs` (
  `node_id` binary(16) NOT NULL,
  `operation` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  PRIMARY KEY (`node_id`),
  CONSTRAINT `node_handoffs_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`) ON DELETE CASCADE,
  CONSTRAINT `node_handoffs_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `node_handoffs_chk_2` CHECK ((`state` in (_utf8mb4'serving',_utf8mb4'preparing',_utf8mb4'offline_ready',_utf8mb4'resuming')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_key_rotations` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `expected_generation` bigint NOT NULL,
  `phase` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `previous_key` varchar(43) COLLATE utf8mb4_bin NOT NULL,
  `public_key` varchar(43) COLLATE utf8mb4_bin DEFAULT NULL,
  `retire_after` bigint DEFAULT NULL,
  PRIMARY KEY (`node_id`),
  UNIQUE KEY `operation_id` (`operation_id`),
  CONSTRAINT `node_key_rotations_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`) ON DELETE CASCADE,
  CONSTRAINT `node_key_rotations_chk_1` CHECK ((`phase` in (_utf8mb4'requested',_utf8mb4'prepared',_utf8mb4'fencing',_utf8mb4'committed')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_native_work` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `credential_generation` bigint NOT NULL,
  `boot_id` binary(16) NOT NULL,
  `fence` binary(16) NOT NULL,
  `target_stream` bigint DEFAULT NULL,
  `token` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `work` json NOT NULL,
  `expires_at` datetime(6) NOT NULL,
  `result_hash` binary(32) DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`node_id`,`operation_id`),
  UNIQUE KEY `token` (`token`),
  KEY `node_native_work_due` (`node_id`,`expires_at`),
  KEY `node_native_work_expiry` (`expires_at`),
  CONSTRAINT `node_native_work_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_notices` (
  `node_id` binary(16) NOT NULL,
  `slot` smallint NOT NULL,
  `generation` binary(16) NOT NULL,
  `event_id` binary(16) NOT NULL,
  `scope` varchar(8) COLLATE utf8mb4_bin NOT NULL,
  `resource_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `retry_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`node_id`,`slot`),
  UNIQUE KEY `event_id` (`event_id`),
  CONSTRAINT `node_notices_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `notification_consumers` (`node_id`) ON DELETE CASCADE,
  CONSTRAINT `node_notices_chk_1` CHECK ((`slot` between 0 and 1023)),
  CONSTRAINT `node_notices_chk_2` CHECK ((`scope` in (_utf8mb4'object',_utf8mb4'bucket',_utf8mb4'storage',_utf8mb4'reset')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_read_permits` (
  `token` binary(16) NOT NULL,
  `read_id` binary(16) NOT NULL,
  PRIMARY KEY (`token`,`read_id`),
  KEY `node_read_permits_read` (`read_id`),
  CONSTRAINT `node_read_permits_ibfk_1` FOREIGN KEY (`token`) REFERENCES `storage_permits` (`token`) ON DELETE CASCADE,
  CONSTRAINT `node_read_permits_ibfk_2` FOREIGN KEY (`read_id`) REFERENCES `node_reads` (`read_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_read_sources` (
  `window_id` binary(16) NOT NULL,
  `source_type` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `location_id` binary(16) NOT NULL,
  PRIMARY KEY (`window_id`,`source_type`,`location_id`),
  KEY `node_read_locations` (`source_type`,`location_id`),
  CONSTRAINT `node_read_sources_ibfk_1` FOREIGN KEY (`window_id`) REFERENCES `node_read_windows` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_read_windows` (
  `id` binary(16) NOT NULL,
  `read_id` binary(16) NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `mapping` json NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `read_id` (`read_id`,`offset_bytes`),
  CONSTRAINT `node_read_windows_ibfk_1` FOREIGN KEY (`read_id`) REFERENCES `node_reads` (`read_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_reads` (
  `read_id` binary(16) NOT NULL,
  `node_id` binary(16) NOT NULL,
  `boot_id` binary(16) NOT NULL,
  `fence` binary(16) NOT NULL,
  `credential_generation` bigint NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `stream_id` bigint NOT NULL,
  `payload_revision` bigint NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `end_bytes` bigint NOT NULL,
  `expires_at` datetime(6) NOT NULL,
  PRIMARY KEY (`read_id`),
  UNIQUE KEY `node_id` (`node_id`,`fence`,`operation_id`),
  KEY `node_reads_expiry` (`expires_at`),
  KEY `node_reads_stream` (`stream_id`,`expires_at`),
  CONSTRAINT `node_reads_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`),
  CONSTRAINT `node_reads_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`),
  CONSTRAINT `node_reads_generation` CHECK (((`credential_generation` > 0) and (`payload_revision` > 0))),
  CONSTRAINT `node_reads_offsets` CHECK (((`offset_bytes` >= 0) and (`end_bytes` >= `offset_bytes`)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_receipts` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `action` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `credential_generation` bigint NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `result` json NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`node_id`,`operation_id`),
  KEY `node_receipts_expiry` (`created_at`),
  CONSTRAINT `node_receipts_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_runtime_samples` (
  `node_id` binary(16) NOT NULL,
  `received_at` datetime(6) NOT NULL,
  `sample` json NOT NULL,
  PRIMARY KEY (`node_id`,`received_at`),
  KEY `node_runtime_sample_time` (`received_at`),
  CONSTRAINT `node_runtime_samples_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_work` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `boot_id` binary(16) NOT NULL,
  `fence` binary(16) NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `task_id` binary(16) DEFAULT NULL,
  `token` binary(16) NOT NULL,
  `plan` json DEFAULT NULL,
  `materials_encrypted` mediumblob,
  `result_hash` binary(32) DEFAULT NULL,
  `expires_at` datetime(6) NOT NULL,
  PRIMARY KEY (`node_id`,`operation_id`),
  KEY `node_work_expiry` (`expires_at`),
  KEY `node_work_task` (`task_id`),
  CONSTRAINT `node_work_node_fk` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`),
  CONSTRAINT `node_work_task_fk` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_write_batches` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `batch_id` bigint NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `end_bytes` bigint NOT NULL,
  `plan` json NOT NULL,
  `ready` tinyint(1) NOT NULL DEFAULT '0',
  `commit_hash` binary(32) DEFAULT NULL,
  PRIMARY KEY (`node_id`,`operation_id`,`batch_id`),
  CONSTRAINT `node_write_batches_ibfk_1` FOREIGN KEY (`node_id`, `operation_id`) REFERENCES `node_writes` (`node_id`, `operation_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_write_permits` (
  `token` binary(16) NOT NULL,
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `batch_id` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`token`),
  KEY `node_id` (`node_id`,`operation_id`),
  CONSTRAINT `node_write_permits_ibfk_1` FOREIGN KEY (`token`) REFERENCES `storage_permits` (`token`) ON DELETE CASCADE,
  CONSTRAINT `node_write_permits_ibfk_2` FOREIGN KEY (`node_id`, `operation_id`) REFERENCES `node_writes` (`node_id`, `operation_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_write_raw` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `source_id` bigint NOT NULL,
  `location_id` binary(16) NOT NULL,
  `size` bigint NOT NULL,
  `digest` binary(16) NOT NULL,
  `content_hash` binary(32) DEFAULT NULL,
  `committed` tinyint(1) NOT NULL,
  PRIMARY KEY (`node_id`,`operation_id`),
  CONSTRAINT `node_write_raw_ibfk_1` FOREIGN KEY (`node_id`, `operation_id`) REFERENCES `node_writes` (`node_id`, `operation_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_write_tails` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `fragment_id` bigint NOT NULL,
  `location_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `object_key` varchar(256) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `size` int NOT NULL,
  `committed` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`node_id`,`operation_id`),
  CONSTRAINT `node_write_tails_ibfk_1` FOREIGN KEY (`node_id`, `operation_id`) REFERENCES `node_writes` (`node_id`, `operation_id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `node_writes` (
  `node_id` binary(16) NOT NULL,
  `operation_id` binary(16) NOT NULL,
  `lease_id` binary(16) NOT NULL,
  `boot_id` binary(16) NOT NULL,
  `fence` binary(16) NOT NULL,
  `credential_generation` bigint NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  `bucket_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `block_key_id` binary(16) DEFAULT NULL,
  `profile` json NOT NULL,
  `intent` json NOT NULL,
  `copy_source` json DEFAULT NULL,
  `next_offset` bigint NOT NULL DEFAULT '0',
  `next_batch` bigint NOT NULL DEFAULT '1',
  `phase` varchar(12) COLLATE utf8mb4_bin NOT NULL DEFAULT 'active',
  `publish_hash` binary(32) DEFAULT NULL,
  `published` json DEFAULT NULL,
  `expires_at` datetime(6) NOT NULL,
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`node_id`,`operation_id`),
  UNIQUE KEY `lease_id` (`lease_id`),
  KEY `stream_id` (`stream_id`),
  KEY `node_writes_expiry` (`phase`,`expires_at`),
  KEY `node_writes_retention` (`phase`,`updated_at`),
  CONSTRAINT `node_writes_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`),
  CONSTRAINT `node_writes_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `nodes` (
  `id` binary(16) NOT NULL,
  `name` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `role` varchar(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT '1',
  `credential_generation` bigint NOT NULL,
  `credential_encrypted` varbinary(256) DEFAULT NULL,
  `run_state` json DEFAULT NULL,
  `report` json DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `last_seen_at` datetime(6) DEFAULT NULL,
  `control_slot` tinyint GENERATED ALWAYS AS (if((`role` = _ascii'control'),1,NULL)) STORED,
  `reported_at` datetime(6) DEFAULT NULL,
  `data_region` varchar(128) COLLATE utf8mb4_bin DEFAULT NULL,
  `data_url` text COLLATE utf8mb4_bin,
  `node_public_key` varchar(43) COLLATE utf8mb4_bin DEFAULT NULL,
  `key_generation` bigint DEFAULT NULL,
  `node_endpoint` text COLLATE utf8mb4_bin,
  `endpoint_generation` bigint DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `name` (`name`),
  UNIQUE KEY `control_slot` (`control_slot`),
  KEY `nodes_data_region` (`data_region`),
  CONSTRAINT `nodes_chk_2` CHECK ((`credential_generation` > 0)),
  CONSTRAINT `nodes_role` CHECK ((`role` in (_utf8mb4'control',_utf8mb4'relay',_utf8mb4'data',_utf8mb4'worker',_utf8mb4'node',_utf8mb4'storage')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `nonce_counters` (
  `block_key_id` binary(16) NOT NULL,
  `type_tag` bigint NOT NULL,
  `reserved_id` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`block_key_id`,`type_tag`),
  CONSTRAINT `nonce_counters_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `nonce_counters_chk_1` CHECK ((`type_tag` between 0 and 31)),
  CONSTRAINT `nonce_counters_chk_2` CHECK ((`reserved_id` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `nonce_observations` (
  `block_key_id` binary(16) NOT NULL,
  `data` json NOT NULL,
  `revision` bigint NOT NULL,
  PRIMARY KEY (`block_key_id`),
  CONSTRAINT `nonce_observations_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `nonce_observations_chk_1` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `notice_membership` (
  `id` tinyint NOT NULL,
  PRIMARY KEY (`id`),
  CONSTRAINT `notice_membership_single` CHECK ((`id` = 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `notification_consumers` (
  `node_id` binary(16) NOT NULL,
  `generation` binary(16) NOT NULL,
  `role` varchar(8) COLLATE utf8mb4_bin NOT NULL,
  `expires_at` datetime(6) NOT NULL,
  PRIMARY KEY (`node_id`),
  CONSTRAINT `notification_consumers_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`) ON DELETE CASCADE,
  CONSTRAINT `notification_consumers_role` CHECK ((`role` in (_utf8mb4'control',_utf8mb4'relay',_utf8mb4'data',_utf8mb4'worker',_utf8mb4'node',_utf8mb4'storage')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `object_time_points` (
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `seq` bigint NOT NULL,
  `seen_us` bigint NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  PRIMARY KEY (`bucket_id`,`object_key`,`seq`),
  KEY `time_points_clock` (`bucket_id`,`seen_us`,`seq`),
  KEY `time_points_stream` (`stream_id`),
  CONSTRAINT `object_time_points_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `bucket_time_windows` (`bucket_id`) ON DELETE CASCADE,
  CONSTRAINT `object_time_points_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `object_version_clocks` (
  `bucket_id` binary(16) NOT NULL,
  `version_seq` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`bucket_id`),
  CONSTRAINT `object_version_clocks_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `object_versions` (
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `seq` bigint NOT NULL,
  `version_id` varchar(36) COLLATE utf8mb4_bin NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  `modified_us` bigint NOT NULL,
  PRIMARY KEY (`bucket_id`,`object_key`,`seq`),
  UNIQUE KEY `bucket_id` (`bucket_id`,`object_key`,`version_id`),
  KEY `object_versions_stream` (`stream_id`),
  CONSTRAINT `object_versions_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `object_versions_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `object_write_receipts` (
  `stream_id` bigint NOT NULL,
  `version_id` varchar(36) COLLATE utf8mb4_bin NOT NULL,
  PRIMARY KEY (`stream_id`),
  CONSTRAINT `object_write_receipts_ibfk_1` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `objects` (
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  `write_token` bigint NOT NULL,
  `catalog_size` bigint DEFAULT NULL,
  `catalog_modified` datetime(6) DEFAULT NULL,
  `catalog_type` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `catalog_category` varchar(16) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ DEFAULT NULL,
  `catalog_public` tinyint(1) DEFAULT NULL,
  `version_switch` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`bucket_id`,`object_key`),
  KEY `objects_catalog_size` (`bucket_id`,`catalog_size`,`object_key`),
  KEY `objects_catalog_modified` (`bucket_id`,`catalog_modified`,`object_key`),
  KEY `objects_stream` (`stream_id`),
  CONSTRAINT `objects_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `objects_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`),
  CONSTRAINT `objects_key` CHECK ((length(`object_key`) between 1 and 1024))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `pack_access_windows` (
  `pack_id` bigint NOT NULL,
  `window_start` datetime(6) NOT NULL,
  `downloads` bigint NOT NULL DEFAULT '0',
  `downloaded_bytes` bigint NOT NULL DEFAULT '0',
  `partial_downloads` bigint NOT NULL DEFAULT '0',
  `useful_bytes` bigint NOT NULL DEFAULT '0',
  `partial_bytes` bigint NOT NULL DEFAULT '0',
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`pack_id`,`window_start`),
  KEY `pack_access_expiry` (`window_start`),
  CONSTRAINT `pack_access_source` FOREIGN KEY (`pack_id`) REFERENCES `packs` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_changes` (
  `pack_id` bigint NOT NULL,
  `generation` bigint NOT NULL DEFAULT '1',
  `next_check_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `reason` varchar(7) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'reuse',
  PRIMARY KEY (`pack_id`),
  KEY `pack_changes_due` (`reason`,`next_check_at`,`pack_id`),
  CONSTRAINT `pack_changes_pack` FOREIGN KEY (`pack_id`) REFERENCES `packs` (`id`) ON DELETE CASCADE,
  CONSTRAINT `pack_changes_generation` CHECK ((`generation` > 0)),
  CONSTRAINT `pack_changes_reason` CHECK ((`reason` in (_utf8mb4'reuse',_utf8mb4'reclaim')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_inputs` (
  `task_id` binary(16) NOT NULL,
  `chunk_id` bigint NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`task_id`,`chunk_id`),
  UNIQUE KEY `pack_inputs_chunk` (`chunk_id`),
  CONSTRAINT `pack_inputs_source` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`),
  CONSTRAINT `pack_inputs_task` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_maintenance` (
  `stream_id` bigint NOT NULL,
  `progress_cursor` bigint NOT NULL DEFAULT '0',
  `generation` bigint NOT NULL DEFAULT '1',
  `next_check_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `reason` varchar(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'pack',
  PRIMARY KEY (`stream_id`),
  KEY `pack_maintenance_due` (`reason`,`next_check_at`,`stream_id`),
  CONSTRAINT `pack_maintenance_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE,
  CONSTRAINT `pack_maintenance_progress` CHECK (((`progress_cursor` >= 0) and (`generation` > 0))),
  CONSTRAINT `pack_maintenance_reason` CHECK ((`reason` in (_ascii'pack',_ascii'repack')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_member_access_windows` (
  `pack_id` bigint NOT NULL,
  `window_start` datetime(6) NOT NULL,
  `chunk_id` bigint NOT NULL,
  `downloads` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`pack_id`,`window_start`,`chunk_id`),
  KEY `pack_member_access_expiry` (`window_start`),
  KEY `pack_member_access_chunk` (`chunk_id`),
  CONSTRAINT `pack_member_access_chunk` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`) ON DELETE CASCADE,
  CONSTRAINT `pack_member_access_pack` FOREIGN KEY (`pack_id`) REFERENCES `packs` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_members` (
  `pack_id` bigint NOT NULL,
  `ordinal` int NOT NULL,
  `chunk_id` bigint NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `encoding_uuid` binary(16) DEFAULT NULL,
  `encoded_size` int DEFAULT NULL,
  `compressed` tinyint(1) DEFAULT NULL,
  `encryption_algorithm` varchar(32) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `block_key_id` binary(16) DEFAULT NULL,
  `nonce` varbinary(12) DEFAULT NULL,
  PRIMARY KEY (`pack_id`,`ordinal`),
  UNIQUE KEY `pack_members_chunk` (`pack_id`,`chunk_id`),
  KEY `members_chunk` (`chunk_id`),
  KEY `pack_members_key` (`block_key_id`),
  CONSTRAINT `members_chunk` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`),
  CONSTRAINT `members_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `members_pack` FOREIGN KEY (`pack_id`) REFERENCES `packs` (`id`) ON DELETE CASCADE,
  CONSTRAINT `members_encoded_size` CHECK ((`encoded_size` between 1 and 4194320)),
  CONSTRAINT `members_nonce_size` CHECK (((`nonce` is null) or (length(`nonce`) = 12))),
  CONSTRAINT `members_offset` CHECK ((`offset_bytes` >= 0)),
  CONSTRAINT `members_ordinal` CHECK ((`ordinal` between 0 and 4095))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_read_shapes` (
  `stream_id` bigint NOT NULL,
  `start_bytes` bigint NOT NULL,
  `end_bytes` bigint NOT NULL,
  `requests` bigint NOT NULL,
  `observed_hour` bigint NOT NULL,
  `saved_gets` bigint NOT NULL,
  PRIMARY KEY (`stream_id`,`start_bytes`,`end_bytes`,`observed_hour`),
  KEY `pack_shapes_expiry` (`observed_hour`),
  CONSTRAINT `pack_read_shapes_ibfk_1` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE,
  CONSTRAINT `pack_read_shapes_chk_1` CHECK (((`start_bytes` >= 0) and (`end_bytes` > `start_bytes`) and (`requests` > 0) and (`saved_gets` >= 0)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pack_repack_queue` (
  `task_id` binary(16) NOT NULL,
  `stream_id` bigint NOT NULL,
  `saved_gets` bigint NOT NULL,
  PRIMARY KEY (`task_id`,`stream_id`),
  KEY `pack_repack_priority` (`task_id`,`saved_gets` DESC,`stream_id`),
  CONSTRAINT `pack_repack_queue_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `packs` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `location_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `encryption_algorithm` varchar(17) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `block_key_id` binary(16) DEFAULT NULL,
  `raw_size` bigint NOT NULL,
  `stored_size` bigint DEFAULT NULL,
  `pack_compressed` tinyint(1) NOT NULL DEFAULT '0',
  `nonce` varbinary(12) DEFAULT NULL,
  `digest` binary(32) DEFAULT NULL,
  `member_count` int NOT NULL,
  `state` varchar(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `owner_task` binary(16) DEFAULT NULL,
  `pack_fingerprint` binary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `unreferenced_at` datetime(6) DEFAULT NULL,
  `deleted_at` datetime(6) DEFAULT NULL,
  `range_checked_at` datetime(6) DEFAULT NULL,
  `stored_at` datetime(6) DEFAULT NULL,
  `quarantined_at` datetime(6) DEFAULT NULL,
  `quarantine_code` varchar(32) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `quarantine_revision` bigint NOT NULL DEFAULT '0',
  `nonce_id` bigint DEFAULT NULL,
  `gc_retry_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `location_id` (`location_id`),
  UNIQUE KEY `packs_storage_id` (`storage_id`,`id`),
  KEY `packs_key` (`block_key_id`),
  KEY `packs_owner` (`owner_task`),
  KEY `packs_gc` (`state`,`unreferenced_at`,`id`),
  KEY `packs_quarantined` (`storage_id`,`quarantined_at`,`id`),
  CONSTRAINT `packs_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `packs_owner` FOREIGN KEY (`owner_task`) REFERENCES `tasks` (`id`) ON DELETE SET NULL,
  CONSTRAINT `packs_storage` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `packs_algorithm` CHECK ((`encryption_algorithm` in (_ascii'none',_ascii'aes-256-gcm',_ascii'chacha20-poly1305'))),
  CONSTRAINT `packs_encryption` CHECK ((((`encryption_algorithm` = _ascii'none') and (`block_key_id` is null)) or ((`encryption_algorithm` <> _ascii'none') and (`block_key_id` is not null)))),
  CONSTRAINT `packs_members` CHECK ((`member_count` between 2 and 4096)),
  CONSTRAINT `packs_nonce` CHECK (((`nonce` is null) or (length(`nonce`) = 12))),
  CONSTRAINT `packs_nonce_id` CHECK ((((`encryption_algorithm` = _ascii'none') and (`nonce_id` is null) and (`nonce` is null) and (`block_key_id` is null)) or ((`encryption_algorithm` <> _ascii'none') and (`block_key_id` is not null) and (((`nonce` is null) and (`nonce_id` is null) and (`state` <> _ascii'ready')) or ((`nonce` is not null) and (`nonce_id` is not null) and (`nonce_id` > 0)))))),
  CONSTRAINT `packs_quarantine` CHECK (((`quarantined_at` is null) = (`quarantine_code` is null))),
  CONSTRAINT `packs_quarantine_revision` CHECK ((`quarantine_revision` >= 0)),
  CONSTRAINT `packs_size` CHECK (((`raw_size` > 0) and ((`stored_size` is null) or (`stored_size` > 0)))),
  CONSTRAINT `packs_state` CHECK ((`state` in (_ascii'preparing',_ascii'ready',_ascii'retired',_ascii'deleting',_ascii'deleted')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `parts` (
  `upload_id` binary(16) NOT NULL,
  `part_number` int NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  `write_token` bigint NOT NULL,
  `quota_size` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`upload_id`,`part_number`),
  KEY `parts_stream` (`stream_id`),
  CONSTRAINT `parts_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`),
  CONSTRAINT `parts_upload` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE CASCADE,
  CONSTRAINT `parts_number` CHECK ((`part_number` between 1 and 10000)),
  CONSTRAINT `parts_quota_size` CHECK ((`quota_size` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `pending_uploads` (
  `chunk_id` bigint NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  `offset_bytes` bigint NOT NULL,
  `staged_size` bigint NOT NULL,
  `cache_key` varchar(40) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `source_pack_id` bigint DEFAULT NULL,
  `owner_task` binary(16) DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `next_retry_at` datetime(6) NOT NULL,
  `attempts` int NOT NULL DEFAULT '0',
  `last_error` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `encoding_policy` json DEFAULT NULL,
  `node_id` binary(16) DEFAULT NULL,
  PRIMARY KEY (`chunk_id`),
  KEY `pending_pack` (`source_pack_id`),
  KEY `pending_due` (`owner_task`,`next_retry_at`,`chunk_id`),
  KEY `pending_stream_offset` (`stream_id`,`offset_bytes`),
  KEY `pending_cache_key` (`cache_key`),
  KEY `pending_uploads_node` (`node_id`,`chunk_id`),
  CONSTRAINT `pending_chunk` FOREIGN KEY (`chunk_id`) REFERENCES `chunks` (`id`),
  CONSTRAINT `pending_owner` FOREIGN KEY (`owner_task`) REFERENCES `tasks` (`id`) ON DELETE SET NULL,
  CONSTRAINT `pending_pack` FOREIGN KEY (`source_pack_id`) REFERENCES `packs` (`id`),
  CONSTRAINT `pending_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE SET NULL,
  CONSTRAINT `pending_attempts` CHECK ((`attempts` >= 0)),
  CONSTRAINT `pending_offset` CHECK ((`offset_bytes` >= 0)),
  CONSTRAINT `pending_size` CHECK ((`staged_size` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `physical_demand` (
  `unit` smallint NOT NULL,
  `physical_id` binary(16) NOT NULL,
  `last_read` bigint NOT NULL,
  `read_count` bigint NOT NULL,
  `served_bytes` bigint NOT NULL,
  `origin_reads` bigint NOT NULL,
  PRIMARY KEY (`unit`,`physical_id`),
  KEY `physical_demand_recent` (`last_read`,`unit`,`physical_id`),
  CONSTRAINT `physical_demand_unit` CHECK ((`unit` between 0 and 3))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `physical_demand_windows` (
  `unit` smallint NOT NULL,
  `physical_id` binary(16) NOT NULL,
  `hour_start` bigint NOT NULL,
  `read_count` bigint NOT NULL,
  `served_bytes` bigint NOT NULL,
  `origin_reads` bigint NOT NULL,
  PRIMARY KEY (`unit`,`physical_id`,`hour_start`),
  KEY `physical_demand_expiry` (`hour_start`,`unit`,`physical_id`),
  CONSTRAINT `physical_demand_window_unit` CHECK ((`unit` between 0 and 3))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `project_members` (
  `user_id` binary(16) NOT NULL,
  `project_id` binary(16) NOT NULL,
  `role` varchar(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `scope` varchar(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (`user_id`,`project_id`),
  KEY `project_members_project` (`project_id`),
  CONSTRAINT `project_members_project` FOREIGN KEY (`project_id`) REFERENCES `projects` (`id`) ON DELETE CASCADE,
  CONSTRAINT `project_members_user` FOREIGN KEY (`user_id`) REFERENCES `web_users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `project_members_role` CHECK ((`role` in (_utf8mb4'reader',_utf8mb4'writer',_utf8mb4'maintainer'))),
  CONSTRAINT `project_members_scope` CHECK ((`scope` in (_utf8mb4'all',_utf8mb4'selected')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `projects` (
  `id` binary(16) NOT NULL,
  `name` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `description` varchar(2000) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT '',
  `builtin` tinyint(1) NOT NULL DEFAULT '0',
  `allow_bucket_create` tinyint(1) NOT NULL DEFAULT '0',
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `name` (`name`),
  CONSTRAINT `projects_description` CHECK ((length(`description`) <= 2000)),
  CONSTRAINT `projects_name` CHECK ((length(`name`) between 1 and 128))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `quota_reservations` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `stream_id` bigint DEFAULT NULL,
  `upload_id` binary(16) DEFAULT NULL,
  `result_stream_id` bigint DEFAULT NULL,
  `closed` tinyint(1) NOT NULL DEFAULT '0',
  `replaced_stream_id` bigint DEFAULT NULL,
  `credit_bytes` bigint NOT NULL DEFAULT '0',
  `logical_bytes` bigint NOT NULL DEFAULT '0',
  `inflight_bytes` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `stream_id` (`stream_id`),
  UNIQUE KEY `upload_id` (`upload_id`),
  UNIQUE KEY `result_stream_id` (`result_stream_id`),
  KEY `reservations_replaced` (`bucket_id`,`object_key`,`replaced_stream_id`),
  CONSTRAINT `reservations_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `reservations_result` FOREIGN KEY (`result_stream_id`) REFERENCES `streams` (`id`) ON DELETE SET NULL,
  CONSTRAINT `reservations_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`),
  CONSTRAINT `reservations_upload` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`),
  CONSTRAINT `reservations_bytes` CHECK (((`credit_bytes` >= 0) and (`logical_bytes` >= 0) and (`inflight_bytes` >= 0))),
  CONSTRAINT `reservations_owner` CHECK (((`stream_id` is null) <> (`upload_id` is null)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `quota_scopes` (
  `scope` varchar(7) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `scope_id` binary(16) NOT NULL,
  `used_bytes` bigint NOT NULL DEFAULT '0',
  `reserved_bytes` bigint NOT NULL DEFAULT '0',
  `inflight_bytes` bigint NOT NULL DEFAULT '0',
  `object_count` bigint NOT NULL DEFAULT '0',
  `bucket_count` bigint NOT NULL DEFAULT '0',
  `logical_bytes_limit` bigint DEFAULT NULL,
  `inflight_bytes_limit` bigint DEFAULT NULL,
  `bucket_count_limit` bigint DEFAULT NULL,
  PRIMARY KEY (`scope`,`scope_id`),
  CONSTRAINT `quota_bytes` CHECK (((`used_bytes` >= 0) and (`reserved_bytes` >= 0) and (`inflight_bytes` >= 0))),
  CONSTRAINT `quota_counts` CHECK (((`object_count` >= 0) and (`bucket_count` >= 0))),
  CONSTRAINT `quota_limits` CHECK ((((`logical_bytes_limit` is null) or (`logical_bytes_limit` >= 0)) and ((`inflight_bytes_limit` is null) or (`inflight_bytes_limit` >= 0)) and ((`bucket_count_limit` is null) or (`bucket_count_limit` >= 0)))),
  CONSTRAINT `quota_scope` CHECK ((`scope` in (_utf8mb4'project',_utf8mb4'bucket')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `quota_writes` (
  `stream_id` bigint NOT NULL,
  `reservation_id` bigint NOT NULL,
  `allocated_bytes` bigint NOT NULL DEFAULT '0',
  `contribution_bytes` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`stream_id`),
  KEY `quota_writes_reservation` (`reservation_id`),
  CONSTRAINT `quota_writes_reservation` FOREIGN KEY (`reservation_id`) REFERENCES `quota_reservations` (`id`) ON DELETE CASCADE,
  CONSTRAINT `quota_writes_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`),
  CONSTRAINT `quota_writes_bytes` CHECK (((`allocated_bytes` >= 0) and (`contribution_bytes` >= 0)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `raw_page_groups` (
  `source_id` bigint NOT NULL,
  `group_no` bigint NOT NULL,
  `hashes` varbinary(8192) NOT NULL,
  PRIMARY KEY (`source_id`,`group_no`),
  CONSTRAINT `raw_page_groups_source_fk` FOREIGN KEY (`source_id`) REFERENCES `raw_sources` (`id`) ON DELETE CASCADE,
  CONSTRAINT `raw_page_groups_chk_1` CHECK ((`group_no` >= 0)),
  CONSTRAINT `raw_page_groups_chk_2` CHECK (((length(`hashes`) between 32 and 8192) and ((length(`hashes`) % 32) = 0)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `raw_processing` (
  `stream_id` bigint NOT NULL,
  `source_id` bigint NOT NULL,
  `payload_revision` bigint NOT NULL,
  `content_hash` binary(32) DEFAULT NULL,
  `source_revision` bigint DEFAULT NULL,
  `token` binary(16) DEFAULT NULL,
  `lease_expires_at` datetime(6) DEFAULT NULL,
  `next_attempt_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `attempts` int NOT NULL DEFAULT '0',
  `last_error` text COLLATE utf8mb4_bin,
  PRIMARY KEY (`stream_id`),
  KEY `raw_processing_due` (`next_attempt_at`,`stream_id`),
  KEY `raw_processing_source_fk` (`source_id`),
  CONSTRAINT `raw_processing_source_fk` FOREIGN KEY (`source_id`) REFERENCES `raw_sources` (`id`) ON DELETE CASCADE,
  CONSTRAINT `raw_processing_stream_fk` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `raw_ranges` (
  `stream_id` bigint NOT NULL,
  `offset_bytes` bigint NOT NULL,
  `length` bigint NOT NULL,
  `source_id` bigint NOT NULL,
  `source_offset` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`stream_id`,`offset_bytes`),
  KEY `raw_ranges_source` (`source_id`),
  CONSTRAINT `raw_ranges_source` FOREIGN KEY (`source_id`) REFERENCES `raw_sources` (`id`),
  CONSTRAINT `raw_ranges_stream` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`) ON DELETE CASCADE,
  CONSTRAINT `raw_ranges_chk_1` CHECK ((`offset_bytes` >= 0)),
  CONSTRAINT `raw_ranges_chk_2` CHECK ((`length` >= 0)),
  CONSTRAINT `raw_ranges_chk_3` CHECK ((`source_offset` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `raw_sources` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `location_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `owner_stream` bigint DEFAULT NULL,
  `medium` varchar(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'local',
  `durability` varchar(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'durable',
  `boot_id` binary(16) DEFAULT NULL,
  `state` varchar(11) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'writing',
  `size` bigint NOT NULL DEFAULT '0',
  `digest` binary(16) DEFAULT NULL,
  `content_hash` binary(32) DEFAULT NULL,
  `upload_id` text COLLATE utf8mb4_bin,
  `revision` bigint NOT NULL DEFAULT '1',
  `profile_revision` bigint NOT NULL,
  `quarantined_at` datetime(6) DEFAULT NULL,
  `quarantine_code` varchar(32) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `unreferenced_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `pending_upload` tinyint(1) NOT NULL DEFAULT '0',
  `processing_task` binary(16) DEFAULT NULL,
  `page_count` bigint DEFAULT NULL,
  `page_size` bigint NOT NULL DEFAULT '1048576',
  `gc_retry_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `raw_sources_location` (`location_id`),
  UNIQUE KEY `raw_sources_content` (`storage_id`,`content_hash`,`size`),
  KEY `raw_sources_cleanup` (`storage_id`,`state`,`unreferenced_at`,`id`),
  KEY `raw_sources_owner` (`owner_stream`),
  KEY `raw_sources_processing` (`processing_task`),
  KEY `raw_sources_sync` (`durability`,`state`,`quarantine_code`,`id`),
  CONSTRAINT `raw_sources_owner` FOREIGN KEY (`owner_stream`) REFERENCES `streams` (`id`) ON DELETE SET NULL,
  CONSTRAINT `raw_sources_processing_fk` FOREIGN KEY (`processing_task`) REFERENCES `tasks` (`id`) ON DELETE SET NULL,
  CONSTRAINT `raw_sources_storage` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `raw_source_page_size` CHECK ((`page_size` in (262144,1048576))),
  CONSTRAINT `raw_sources_chk_2` CHECK ((`durability` in (_ascii'durable',_ascii'buffered',_ascii'volatile'))),
  CONSTRAINT `raw_sources_chk_3` CHECK ((`state` in (_ascii'writing',_ascii'ready',_ascii'unavailable',_ascii'deleting'))),
  CONSTRAINT `raw_sources_chk_4` CHECK ((`size` >= 0)),
  CONSTRAINT `raw_sources_chk_5` CHECK ((`revision` > 0)),
  CONSTRAINT `raw_sources_chk_6` CHECK ((`profile_revision` > 0)),
  CONSTRAINT `raw_sources_chk_7` CHECK (((`state` <> _ascii'ready') or (`digest` is not null))),
  CONSTRAINT `raw_sources_chk_8` CHECK (((`medium` = _ascii'memory') = (`boot_id` is not null))),
  CONSTRAINT `raw_sources_chk_9` CHECK ((`page_count` >= 0)),
  CONSTRAINT `raw_sources_medium` CHECK ((`medium` in (_ascii'local',_ascii'memory',_ascii'shared')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `raw_uploads` (
  `source_id` bigint NOT NULL,
  `token` binary(16) DEFAULT NULL,
  `deduplicate` tinyint(1) NOT NULL,
  `background` tinyint(1) NOT NULL,
  `content_hash` binary(32) DEFAULT NULL,
  `next_attempt_at` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `attempts` int NOT NULL DEFAULT '0',
  `last_error` text COLLATE utf8mb4_bin,
  `node_id` binary(16) DEFAULT NULL,
  PRIMARY KEY (`source_id`),
  KEY `raw_uploads_due` (`next_attempt_at`,`source_id`),
  KEY `raw_uploads_node` (`node_id`,`next_attempt_at`,`source_id`),
  CONSTRAINT `raw_uploads_source` FOREIGN KEY (`source_id`) REFERENCES `raw_sources` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `redundancy_backlogs` (
  `id` binary(16) NOT NULL,
  `max_pending_keys` int NOT NULL,
  `queued_keys` int NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  CONSTRAINT `redundancy_backlogs_ibfk_1` FOREIGN KEY (`id`) REFERENCES `redundancy_links` (`id`) ON DELETE CASCADE,
  CONSTRAINT `redundancy_queue_capacity` CHECK ((`max_pending_keys` between 1 and 1000000)),
  CONSTRAINT `redundancy_queue_full` CHECK ((`queued_keys` <= `max_pending_keys`)),
  CONSTRAINT `redundancy_queue_nonnegative` CHECK ((`queued_keys` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `redundancy_catalog` (
  `singleton` tinyint NOT NULL DEFAULT '1',
  PRIMARY KEY (`singleton`),
  CONSTRAINT `redundancy_catalog_singleton` CHECK ((`singleton` = 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `redundancy_links` (
  `id` binary(16) NOT NULL,
  `source_bucket` binary(16) NOT NULL,
  `target_bucket` binary(16) DEFAULT NULL,
  `external_bucket` binary(16) DEFAULT NULL,
  `target_prefix` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `source_domain` binary(32) NOT NULL,
  `source_space` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `target_domain` binary(32) NOT NULL,
  `target_space` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `settings` json NOT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `scan_credit` int NOT NULL DEFAULT '0',
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL DEFAULT 'preparing',
  `reconcile_prefix` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `reconciled_at` datetime(6) DEFAULT NULL,
  `next_reconcile_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `synchronous` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `redundancy_links_destination` (`source_bucket`,`target_domain`),
  KEY `redundancy_links_source` (`source_bucket`,`id`),
  KEY `redundancy_links_source_domain` (`source_domain`),
  KEY `redundancy_links_target_domain` (`target_domain`),
  KEY `redundancy_links_target` (`target_bucket`),
  KEY `redundancy_links_external` (`external_bucket`),
  KEY `redundancy_links_due` (`state`,`next_reconcile_at`,`id`),
  KEY `redundancy_links_admission` (`source_bucket`,`synchronous`,`state`,`id`),
  CONSTRAINT `redundancy_links_ibfk_1` FOREIGN KEY (`id`) REFERENCES `transfer_runs` (`task_id`),
  CONSTRAINT `redundancy_links_ibfk_2` FOREIGN KEY (`source_bucket`) REFERENCES `buckets` (`id`),
  CONSTRAINT `redundancy_links_ibfk_3` FOREIGN KEY (`target_bucket`) REFERENCES `buckets` (`id`),
  CONSTRAINT `redundancy_links_ibfk_4` FOREIGN KEY (`external_bucket`) REFERENCES `external_buckets` (`id`),
  CONSTRAINT `redundancy_links_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `redundancy_links_chk_2` CHECK ((`scan_credit` between 0 and 64)),
  CONSTRAINT `redundancy_links_chk_3` CHECK ((`state` in (_utf8mb4'preparing',_utf8mb4'active',_utf8mb4'reconciling',_utf8mb4'catchup',_utf8mb4'idle',_utf8mb4'pausing',_utf8mb4'paused',_utf8mb4'removing'))),
  CONSTRAINT `redundancy_links_chk_4` CHECK (((`target_bucket` is null) <> (`external_bucket` is null))),
  CONSTRAINT `redundancy_links_chk_5` CHECK (((`target_bucket` is null) or (`source_bucket` <> `target_bucket`))),
  CONSTRAINT `redundancy_links_chk_6` CHECK (((length(`target_prefix`) <= 1024) and (length(`reconcile_prefix`) <= 1024))),
  CONSTRAINT `redundancy_synchronous_local` CHECK (((`synchronous` = 0) or (`target_bucket` is not null)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `replica_publications` (
  `id` binary(16) NOT NULL,
  `source_bucket` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `source_pin` bigint DEFAULT NULL,
  `phase` varchar(16) COLLATE utf8mb4_bin NOT NULL DEFAULT 'admitted',
  `early_ack` tinyint(1) NOT NULL DEFAULT '0',
  `intent` json DEFAULT NULL,
  `intent_hash` binary(32) DEFAULT NULL,
  `result` json DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  KEY `source_bucket` (`source_bucket`),
  KEY `replica_publications_pin` (`source_pin`),
  KEY `replica_publications_recovery` (`phase`,`updated_at`,`id`),
  CONSTRAINT `replica_publications_ibfk_1` FOREIGN KEY (`source_bucket`) REFERENCES `buckets` (`id`),
  CONSTRAINT `replica_publications_ibfk_2` FOREIGN KEY (`source_pin`) REFERENCES `streams` (`id`),
  CONSTRAINT `replica_publications_chk_1` CHECK ((`phase` in (_utf8mb4'admitted',_utf8mb4'preparing',_utf8mb4'published',_utf8mb4'aborted'))),
  CONSTRAINT `replica_publications_chk_2` CHECK ((length(`object_key`) between 1 and 1024)),
  CONSTRAINT `replica_publications_chk_3` CHECK (((`intent_hash` is null) or (length(`intent_hash`) = 32)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `replica_targets` (
  `publication_id` binary(16) NOT NULL,
  `link_id` binary(16) NOT NULL,
  `link_revision` bigint NOT NULL,
  `target_bucket` binary(16) NOT NULL,
  `target_key` varbinary(1024) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `profile_revision` bigint NOT NULL,
  `authority` json NOT NULL,
  `permissions` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `expected_version` bigint DEFAULT NULL,
  `candidate` bigint DEFAULT NULL,
  `task_id` binary(16) DEFAULT NULL,
  `phase` varchar(16) COLLATE utf8mb4_bin NOT NULL DEFAULT 'admitted',
  PRIMARY KEY (`publication_id`,`link_id`),
  UNIQUE KEY `replica_targets_task` (`task_id`),
  KEY `target_bucket` (`target_bucket`),
  KEY `storage_id` (`storage_id`),
  KEY `replica_targets_link` (`link_id`,`phase`,`publication_id`),
  KEY `replica_targets_candidate` (`candidate`),
  CONSTRAINT `replica_targets_ibfk_1` FOREIGN KEY (`publication_id`) REFERENCES `replica_publications` (`id`) ON DELETE CASCADE,
  CONSTRAINT `replica_targets_ibfk_2` FOREIGN KEY (`target_bucket`) REFERENCES `buckets` (`id`),
  CONSTRAINT `replica_targets_ibfk_3` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `replica_targets_ibfk_4` FOREIGN KEY (`candidate`) REFERENCES `streams` (`id`),
  CONSTRAINT `replica_targets_ibfk_5` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`),
  CONSTRAINT `replica_targets_chk_1` CHECK ((`link_revision` > 0)),
  CONSTRAINT `replica_targets_chk_2` CHECK ((`profile_revision` > 0)),
  CONSTRAINT `replica_targets_chk_3` CHECK ((`phase` in (_utf8mb4'admitted',_utf8mb4'preparing',_utf8mb4'prepared',_utf8mb4'published',_utf8mb4'aborted'))),
  CONSTRAINT `replica_targets_chk_4` CHECK ((length(`target_key`) between 1 and 1024))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `runtime_samples` (
  `sampled_at` datetime(6) NOT NULL,
  `data` json NOT NULL,
  PRIMARY KEY (`sampled_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `runtime_settings` (
  `section` varchar(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `value` json NOT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `is_default` tinyint(1) NOT NULL DEFAULT '1',
  PRIMARY KEY (`section`),
  CONSTRAINT `runtime_settings_revision` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `s3_credential_grants` (
  `access_key` varchar(128) CHARACTER SET utf8mb4 /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `actions` smallint unsigned NOT NULL,
  PRIMARY KEY (`access_key`,`bucket_id`),
  KEY `credential_grants_bucket` (`bucket_id`),
  CONSTRAINT `credential_grants_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `credential_grants_credential` FOREIGN KEY (`access_key`) REFERENCES `s3_credentials` (`access_key_id`) ON DELETE CASCADE,
  CONSTRAINT `credential_grants_actions` CHECK ((`actions` between 0 and 2047))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `s3_credentials` (
  `access_key_id` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `secret_encrypted` blob NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT '1',
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `project_id` binary(16) NOT NULL,
  `authorization_revision` bigint NOT NULL DEFAULT '0',
  `label` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT '',
  `expires_at` datetime(6) DEFAULT NULL,
  `last_used_at` datetime(6) DEFAULT NULL,
  `created_by` binary(16) DEFAULT NULL,
  PRIMARY KEY (`access_key_id`),
  KEY `s3_credentials_project` (`project_id`),
  KEY `s3_credentials_creator` (`created_by`),
  CONSTRAINT `s3_credentials_creator` FOREIGN KEY (`created_by`) REFERENCES `web_users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `s3_credentials_project` FOREIGN KEY (`project_id`) REFERENCES `projects` (`id`),
  CONSTRAINT `s3_credentials_label` CHECK ((length(`label`) <= 128))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `session_refresh_tokens` (
  `id` binary(16) NOT NULL,
  `session_id` binary(16) NOT NULL,
  `family_id` binary(16) NOT NULL,
  `token_hash` binary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `last_used_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `expires_at` datetime(6) NOT NULL,
  `revoked_at` datetime(6) DEFAULT NULL,
  `replaced_by` binary(16) DEFAULT NULL,
  `active_session` binary(16) GENERATED ALWAYS AS (if((`revoked_at` is null),`session_id`,NULL)) VIRTUAL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `token_hash` (`token_hash`),
  UNIQUE KEY `refresh_active` (`active_session`),
  KEY `refresh_session` (`session_id`),
  KEY `refresh_successor` (`replaced_by`),
  KEY `refresh_expiry` (`revoked_at`,`expires_at`),
  CONSTRAINT `refresh_session` FOREIGN KEY (`session_id`) REFERENCES `sessions` (`id`) ON DELETE CASCADE,
  CONSTRAINT `refresh_successor` FOREIGN KEY (`replaced_by`) REFERENCES `session_refresh_tokens` (`id`) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `sessions` (
  `id` binary(16) NOT NULL,
  `token_hash` binary(32) NOT NULL,
  `user_id` binary(16) NOT NULL,
  `csrf_hash` binary(32) NOT NULL,
  `expires_at` datetime(6) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `last_seen_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `reauthenticated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `auth_revision` bigint NOT NULL DEFAULT '0',
  `user_agent` varchar(512) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT '',
  PRIMARY KEY (`id`),
  UNIQUE KEY `token_hash` (`token_hash`),
  KEY `sessions_expiry` (`expires_at`),
  KEY `sessions_user_created` (`user_id`,`created_at` DESC,`id` DESC),
  CONSTRAINT `sessions_user` FOREIGN KEY (`user_id`) REFERENCES `web_users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `sessions_user_agent` CHECK ((length(`user_agent`) <= 512))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `setup_tokens` (
  `id` tinyint unsigned NOT NULL,
  `token_hash` binary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `expires_at` datetime(6) NOT NULL,
  PRIMARY KEY (`id`),
  CONSTRAINT `setup_singleton` CHECK ((`id` = 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `staging_objects` (
  `storage_id` binary(16) NOT NULL,
  `object_key` varchar(256) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `size` bigint NOT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `gc_retry_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`storage_id`,`object_key`),
  KEY `staging_objects_age` (`created_at`),
  CONSTRAINT `staging_objects_ibfk_1` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_backup_discards` (
  `media_id` binary(16) NOT NULL,
  `fragment_id` binary(16) NOT NULL,
  `receipt` json NOT NULL,
  `ready_at` bigint NOT NULL,
  `token` binary(16) DEFAULT NULL,
  `removed` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`media_id`,`fragment_id`),
  KEY `storage_backup_discard_due` (`removed`,`ready_at`,`media_id`,`fragment_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_backup_files` (
  `backup_id` binary(16) NOT NULL,
  `sequence` bigint NOT NULL,
  `shard` smallint NOT NULL,
  `media_id` binary(16) NOT NULL,
  `receipt` json NOT NULL,
  `verified_at` bigint DEFAULT NULL,
  PRIMARY KEY (`backup_id`,`sequence`,`shard`),
  KEY `storage_backup_recheck` (`backup_id`,`verified_at`,`sequence`,`shard`),
  KEY `storage_backup_location` (`media_id`,`backup_id`),
  CONSTRAINT `storage_backup_file_slot` FOREIGN KEY (`backup_id`) REFERENCES `storage_backups` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_backup_moves` (
  `job_id` binary(16) NOT NULL,
  `backup_id` binary(16) NOT NULL,
  `sequence` int NOT NULL,
  `shard` int NOT NULL,
  `receipt` json NOT NULL,
  `copied` tinyint(1) NOT NULL DEFAULT '0',
  `removed` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`job_id`,`backup_id`,`sequence`,`shard`),
  KEY `storage_backup_move_slot` (`backup_id`),
  CONSTRAINT `storage_backup_move_job` FOREIGN KEY (`job_id`) REFERENCES `storage_member_moves` (`id`),
  CONSTRAINT `storage_backup_move_slot` FOREIGN KEY (`backup_id`) REFERENCES `storage_backups` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_backup_scans` (
  `cluster_id` binary(16) NOT NULL,
  `after_id` binary(16) NOT NULL,
  `verify_since` bigint NOT NULL DEFAULT '0',
  `through_id` binary(16) NOT NULL DEFAULT '\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0',
  `last_served` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`cluster_id`),
  KEY `storage_backup_scan_due` (`last_served`,`cluster_id`),
  CONSTRAINT `storage_backup_scan_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_backups` (
  `id` binary(16) NOT NULL,
  `operation` binary(16) NOT NULL,
  `ordinal` smallint NOT NULL,
  `verify_since` bigint NOT NULL DEFAULT '0',
  `storage_group` varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,
  `created_at` bigint NOT NULL,
  `verified_at` bigint DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `storage_backup_ordinal` (`operation`,`ordinal`),
  UNIQUE KEY `storage_backup_domain` (`operation`,`storage_group`),
  KEY `storage_backup_debt` (`verified_at`,`created_at`,`id`),
  CONSTRAINT `storage_backup_payload` FOREIGN KEY (`operation`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_backup_bounds` CHECK (((`ordinal` >= 0) and (`ordinal` < 256)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_cluster_history` (
  `cluster_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `manifest` json NOT NULL,
  `digest` char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (`cluster_id`,`revision`),
  CONSTRAINT `storage_cluster_history_ibfk_1` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`),
  CONSTRAINT `storage_cluster_history_revision` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_cluster_lock` (
  `id` int NOT NULL,
  PRIMARY KEY (`id`),
  CONSTRAINT `storage_cluster_lock_singleton` CHECK ((`id` = 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_cluster_runs` (
  `id` binary(16) NOT NULL,
  `cluster_id` binary(16) NOT NULL,
  `media_id` binary(16) DEFAULT NULL,
  `revision` bigint NOT NULL,
  `layout` json NOT NULL,
  `kind` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `cursor_id` binary(16) NOT NULL,
  `ceiling` binary(16) NOT NULL,
  `check_token` binary(16) DEFAULT NULL,
  `lease_until` bigint NOT NULL DEFAULT '0',
  `checked` bigint NOT NULL DEFAULT '0',
  `byte_count` bigint NOT NULL DEFAULT '0',
  `bytes_per_second` bigint NOT NULL,
  `last_error` text COLLATE utf8mb4_bin,
  `backup_group` varchar(128) COLLATE utf8mb4_bin DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `storage_run_due` (`state`,`lease_until`,`id`),
  KEY `storage_run_cluster` (`cluster_id`,`state`),
  CONSTRAINT `storage_run_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`),
  CONSTRAINT `storage_run_kind` CHECK ((`kind` in (_utf8mb4'rebuild',_utf8mb4'scrub',_utf8mb4'sync'))),
  CONSTRAINT `storage_run_state` CHECK ((`state` in (_utf8mb4'objects',_utf8mb4'snapshots',_utf8mb4'completed',_utf8mb4'cancelled')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_clusters` (
  `id` binary(16) NOT NULL,
  `name` varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `revision` bigint NOT NULL,
  `policy` json NOT NULL,
  `manifest` json NOT NULL,
  `allocation_group` binary(16) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `name` (`name`),
  CONSTRAINT `storage_clusters_revision` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_devices` (
  `media_id` binary(16) NOT NULL,
  `node_id` binary(16) NOT NULL,
  `cluster_id` binary(16) DEFAULT NULL,
  `observed_at` bigint NOT NULL,
  `announcement` json NOT NULL,
  PRIMARY KEY (`media_id`),
  UNIQUE KEY `node_id` (`node_id`),
  KEY `cluster_id` (`cluster_id`),
  CONSTRAINT `storage_devices_ibfk_1` FOREIGN KEY (`node_id`) REFERENCES `nodes` (`id`),
  CONSTRAINT `storage_devices_ibfk_2` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_fragments` (
  `id` binary(16) NOT NULL,
  `operation` binary(16) NOT NULL,
  `media_id` binary(16) NOT NULL,
  `sequence` bigint NOT NULL,
  `copy_index` int NOT NULL,
  `shard_index` int NOT NULL,
  `header` blob NOT NULL,
  `file_bytes` bigint NOT NULL,
  `required` tinyint(1) NOT NULL,
  `root` blob,
  `commitment` blob,
  `deleted` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `storage_fragment_slot` (`operation`,`sequence`,`copy_index`,`shard_index`),
  KEY `storage_fragment_media` (`media_id`,`operation`),
  KEY `storage_fragment_reclaim` (`operation`,`deleted`,`id`),
  CONSTRAINT `storage_fragment_operation` FOREIGN KEY (`operation`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_fragment_copy` CHECK ((`copy_index` between 0 and 255)),
  CONSTRAINT `storage_fragment_header` CHECK ((length(`header`) = 320)),
  CONSTRAINT `storage_fragment_receipt` CHECK ((((`root` is null) and (`commitment` is null)) or ((`root` is not null) and (`commitment` is not null) and (length(`root`) = 32) and (length(`commitment`) = 32)))),
  CONSTRAINT `storage_fragment_sequence` CHECK ((`sequence` between 0 and 4294967295)),
  CONSTRAINT `storage_fragment_shard` CHECK ((`shard_index` between 0 and 255)),
  CONSTRAINT `storage_fragment_size` CHECK ((`file_bytes` >= 432))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_gates` (
  `storage_id` binary(16) NOT NULL,
  `direction` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  PRIMARY KEY (`storage_id`,`direction`),
  CONSTRAINT `storage_gates_ibfk_1` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_journal_publications` (
  `id` binary(16) NOT NULL,
  `namespace_id` binary(16) NOT NULL,
  `cluster_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `manifest_revision` bigint NOT NULL,
  `proof` json NOT NULL,
  `settled` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `storage_journal_publication_revision` (`namespace_id`,`revision`),
  CONSTRAINT `storage_journal_publications_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `storage_journal_publications_chk_2` CHECK ((`manifest_revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_journal_receipts` (
  `namespace_id` binary(16) NOT NULL,
  `media_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  PRIMARY KEY (`namespace_id`,`media_id`),
  CONSTRAINT `storage_journal_receipts_chk_1` CHECK ((`revision` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_journal_sources` (
  `operation` binary(16) NOT NULL,
  `namespace_id` binary(16) NOT NULL,
  `path` varchar(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `allocated_revision` bigint NOT NULL DEFAULT '0',
  `cursor_id` binary(16) NOT NULL,
  `file_id` binary(16) DEFAULT NULL,
  `published_revision` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`operation`),
  KEY `storage_journal_source_file` (`file_id`),
  KEY `storage_journal_pending` (`namespace_id`,`allocated_revision`,`revision`,`operation`),
  CONSTRAINT `storage_journal_source_file` FOREIGN KEY (`file_id`) REFERENCES `journal_files` (`id`) ON DELETE SET NULL,
  CONSTRAINT `storage_journal_source_payload` FOREIGN KEY (`operation`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_journal_sources_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `storage_journal_sources_chk_2` CHECK ((`allocated_revision` >= 0)),
  CONSTRAINT `storage_journal_sources_chk_3` CHECK ((`published_revision` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_maintenance` (
  `storage_id` binary(16) NOT NULL,
  `policy` varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `last_scheduled_at` datetime(6) NOT NULL,
  PRIMARY KEY (`storage_id`,`policy`),
  CONSTRAINT `storage_maintenance_storage_fk` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_member_moves` (
  `id` binary(16) NOT NULL,
  `cluster_id` binary(16) NOT NULL,
  `group_id` binary(16) NOT NULL,
  `source_media` binary(16) NOT NULL,
  `target_media` binary(16) NOT NULL,
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `created_at` bigint NOT NULL,
  `checked_at` bigint NOT NULL DEFAULT '0',
  `bytes_per_second` bigint NOT NULL,
  `handoff_operation` binary(16) DEFAULT NULL,
  `interrupted` tinyint(1) NOT NULL DEFAULT '0',
  `copy_token` binary(16) DEFAULT NULL,
  `io_only_until` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  KEY `storage_move_due` (`state`,`checked_at`,`id`),
  KEY `storage_move_source` (`cluster_id`,`source_media`,`state`),
  KEY `storage_move_target` (`cluster_id`,`target_media`,`state`),
  KEY `storage_move_handoff` (`handoff_operation`,`state`),
  CONSTRAINT `storage_move_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`),
  CONSTRAINT `storage_move_members` CHECK (((`source_media` <> `target_media`) and (`bytes_per_second` > 0))),
  CONSTRAINT `storage_move_state` CHECK ((`state` in (_utf8mb4'moving',_utf8mb4'paused',_utf8mb4'reverting',_utf8mb4'cleaning',_utf8mb4'undo_cleanup',_utf8mb4'completed',_utf8mb4'cancelled')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_object_writes` (
  `operation` binary(16) NOT NULL,
  `owner` binary(16) NOT NULL,
  `condition` json NOT NULL,
  `previous` binary(16) DEFAULT NULL,
  PRIMARY KEY (`operation`),
  KEY `storage_object_previous` (`previous`),
  CONSTRAINT `storage_object_previous` FOREIGN KEY (`previous`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_object_write` FOREIGN KEY (`operation`) REFERENCES `storage_payloads` (`operation`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_objects` (
  `namespace_id` binary(16) NOT NULL,
  `payload_id` binary(16) NOT NULL,
  `path_hash` binary(32) NOT NULL,
  `path` varbinary(1024) NOT NULL,
  `revision` bigint NOT NULL DEFAULT '0',
  `head` binary(16) DEFAULT NULL,
  `pending` binary(16) DEFAULT NULL,
  `modified` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`namespace_id`,`payload_id`),
  UNIQUE KEY `storage_object_path` (`namespace_id`,`path_hash`),
  KEY `storage_object_head` (`head`),
  KEY `storage_object_pending` (`pending`),
  KEY `storage_objects_listing` (`namespace_id`,`path`),
  CONSTRAINT `storage_object_head` FOREIGN KEY (`head`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_object_pending` FOREIGN KEY (`pending`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_object_revision` CHECK ((`revision` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_payloads` (
  `operation` binary(16) NOT NULL,
  `namespace_id` binary(16) NOT NULL,
  `payload_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `cluster_id` binary(16) NOT NULL,
  `intent` json NOT NULL,
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL DEFAULT 'prepared',
  `write_until` bigint NOT NULL DEFAULT '0',
  `protected_until` bigint NOT NULL DEFAULT '0',
  `collect_after` bigint NOT NULL DEFAULT '0',
  `collect_cursor` binary(16) DEFAULT NULL,
  `collect_token` binary(16) DEFAULT NULL,
  PRIMARY KEY (`operation`),
  UNIQUE KEY `storage_payload_identity` (`namespace_id`,`payload_id`,`revision`),
  KEY `storage_payload_collection` (`namespace_id`,`state`,`collect_after`,`operation`),
  KEY `storage_backup_scan_payload` (`cluster_id`,`state`,`operation`),
  KEY `storage_backup_scan_window` (`cluster_id`,`operation`),
  CONSTRAINT `storage_payload_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`),
  CONSTRAINT `storage_payload_protection` CHECK ((`protected_until` >= 0)),
  CONSTRAINT `storage_payload_revision` CHECK ((`revision` > 0)),
  CONSTRAINT `storage_payload_state` CHECK ((`state` in (_utf8mb4'prepared',_utf8mb4'published',_utf8mb4'retired'))),
  CONSTRAINT `storage_payloads_chk_1` CHECK ((`collect_after` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_permits` (
  `token` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `direction` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `holder` binary(16) NOT NULL,
  `expires_at` datetime(6) NOT NULL,
  PRIMARY KEY (`token`),
  KEY `storage_permit_usage` (`storage_id`,`direction`,`expires_at`),
  CONSTRAINT `storage_permits_ibfk_1` FOREIGN KEY (`storage_id`, `direction`) REFERENCES `storage_gates` (`storage_id`, `direction`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_profiles` (
  `storage_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `connect_timeout` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '5s',
  `request_timeout` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '30s',
  `max_retries` int NOT NULL DEFAULT '3',
  `retry_timeout` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '120s',
  `priority_aging` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '30s',
  `min_storage_duration` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '0s',
  `unreferenced_grace` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '48h',
  `deleted_chunk_retention` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '7d',
  `upload_retention` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '24h',
  `cache_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `cache_soft_limit` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `cache_entries` bigint DEFAULT NULL,
  `upload_cache` tinyint(1) NOT NULL DEFAULT '0',
  `upload_cache_size` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `compression_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `compression_strategy` varchar(8) COLLATE ascii_bin NOT NULL DEFAULT 'always',
  `compression_level` int NOT NULL DEFAULT '6',
  `compression_sample_level` int NOT NULL DEFAULT '3',
  `compression_min_savings_percent` int NOT NULL DEFAULT '2',
  `compression_min_savings_bytes` bigint NOT NULL DEFAULT '256',
  `pack_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `pack_max_size` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '32MiB',
  `pack_upload_flush_timeout` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '60s',
  `pack_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '1h',
  `pack_reuse_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '5m',
  `pack_reclaim_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '30m',
  `pack_repack_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '24h',
  `pack_repack_cooldown` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '1h',
  `pack_reclaim_min_savings_bytes` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '4MiB',
  `pack_range_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `pack_range_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '15m',
  `pack_range_window` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '24h',
  `pack_range_min_downloads` int NOT NULL DEFAULT '8',
  `pack_range_min_savings_percent` int NOT NULL DEFAULT '50',
  `pack_range_min_savings_bytes` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '64MiB',
  `pack_range_repack_after` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '30d',
  `pack_range_repack_window` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '7d',
  `pack_range_repack_retry_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '7d',
  `pack_concurrency` int NOT NULL DEFAULT '1',
  `integrity_concurrency` int NOT NULL DEFAULT '1',
  `integrity_rps` bigint DEFAULT NULL,
  `integrity_bandwidth` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `integrity_batch_timeout` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '30s',
  `read_concurrency` int DEFAULT NULL,
  `upload_concurrency` int DEFAULT NULL,
  `control_concurrency` int DEFAULT NULL,
  `pack_byte_budget` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `integrity_byte_budget` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `maintenance_concurrency` int DEFAULT NULL,
  `maintenance_byte_budget` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `migration_concurrency` int DEFAULT NULL,
  `migration_byte_budget` varchar(32) COLLATE ascii_bin DEFAULT NULL,
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `cdc_enabled` tinyint(1) NOT NULL DEFAULT '1',
  `deduplication_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `multipart_idle_timeout` varchar(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '24h',
  `min_free_space` varchar(32) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `write_processing` varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'inline',
  `upload_cache_overflow` varchar(16) COLLATE ascii_bin NOT NULL DEFAULT 'fallback',
  `write_durability` varchar(16) COLLATE ascii_bin NOT NULL DEFAULT 'durable',
  `write_flush_interval` bigint NOT NULL DEFAULT '0',
  `write_backlog_max_age` bigint NOT NULL DEFAULT '300',
  `background_scheduling` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT 'balanced',
  `public_cache_validation` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT 'strict',
  `public_cache_refresh_interval` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '1s',
  `public_cache_max_age` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '5s',
  `read_source_validation` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT 'strict',
  `source_validation_max_age` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT '5s',
  `read_integrity` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT 'inline',
  `file_delivery` varchar(32) COLLATE ascii_bin NOT NULL DEFAULT 'application',
  `file_delivery_prefix` varchar(512) COLLATE ascii_bin DEFAULT NULL,
  `cors_cache_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `http_compression_enabled` tinyint(1) NOT NULL DEFAULT '1',
  `relay_region` varchar(128) COLLATE ascii_bin DEFAULT NULL,
  PRIMARY KEY (`storage_id`),
  CONSTRAINT `storage_profiles_storage` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`) ON DELETE CASCADE,
  CONSTRAINT `storage_background_scheduling` CHECK ((`background_scheduling` in (_ascii'balanced',_ascii'foreground'))),
  CONSTRAINT `storage_delivery_prefix` CHECK ((((`file_delivery` = _ascii'application') and (`file_delivery_prefix` is null)) or ((`file_delivery` <> _ascii'application') and (`file_delivery_prefix` is not null)))),
  CONSTRAINT `storage_file_delivery` CHECK ((`file_delivery` in (_ascii'application',_ascii'x_accel_redirect',_ascii'x_sendfile'))),
  CONSTRAINT `storage_profiles_cache_entries` CHECK (((`cache_entries` is null) or (`cache_entries` > 0))),
  CONSTRAINT `storage_profiles_compression_bytes` CHECK ((`compression_min_savings_bytes` >= 0)),
  CONSTRAINT `storage_profiles_compression_percent` CHECK ((`compression_min_savings_percent` between 0 and 100)),
  CONSTRAINT `storage_profiles_compression_strategy` CHECK ((`compression_strategy` in (_ascii'never',_ascii'always',_ascii'sample'))),
  CONSTRAINT `storage_profiles_control` CHECK (((`control_concurrency` is null) or (`control_concurrency` > 0))),
  CONSTRAINT `storage_profiles_integrity_concurrency` CHECK ((`integrity_concurrency` > 0)),
  CONSTRAINT `storage_profiles_integrity_rps` CHECK (((`integrity_rps` is null) or (`integrity_rps` > 0))),
  CONSTRAINT `storage_profiles_maintenance` CHECK (((`maintenance_concurrency` is null) or (`maintenance_concurrency` > 0))),
  CONSTRAINT `storage_profiles_max_retries` CHECK ((`max_retries` between 0 and 100)),
  CONSTRAINT `storage_profiles_migration` CHECK (((`migration_concurrency` is null) or (`migration_concurrency` > 0))),
  CONSTRAINT `storage_profiles_pack_concurrency` CHECK ((`pack_concurrency` > 0)),
  CONSTRAINT `storage_profiles_pack_downloads` CHECK ((`pack_range_min_downloads` > 0)),
  CONSTRAINT `storage_profiles_pack_percent` CHECK ((`pack_range_min_savings_percent` between 1 and 100)),
  CONSTRAINT `storage_profiles_read` CHECK (((`read_concurrency` is null) or (`read_concurrency` > 0))),
  CONSTRAINT `storage_profiles_revision` CHECK ((`revision` > 0)),
  CONSTRAINT `storage_profiles_upload` CHECK (((`upload_concurrency` is null) or (`upload_concurrency` > 0))),
  CONSTRAINT `storage_public_cache_validation` CHECK ((`public_cache_validation` in (_ascii'strict',_ascii'background'))),
  CONSTRAINT `storage_read_integrity` CHECK ((`read_integrity` in (_ascii'inline',_ascii'background',_ascii'off'))),
  CONSTRAINT `storage_source_validation` CHECK ((`read_source_validation` in (_ascii'strict',_ascii'background'))),
  CONSTRAINT `storage_upload_overflow_check` CHECK ((`upload_cache_overflow` in (_ascii'fallback',_ascii'reject'))),
  CONSTRAINT `storage_write_durability` CHECK ((`write_durability` in (_ascii'durable',_ascii'buffered',_ascii'volatile')))
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

CREATE TABLE `storage_recovery_catalogs` (
  `id` binary(16) NOT NULL,
  `namespace_id` binary(16) NOT NULL,
  `anchor` json NOT NULL,
  `publication` json DEFAULT NULL,
  `indexed_revision` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_recovery_cursors` (
  `catalog` binary(16) NOT NULL,
  `media` binary(16) NOT NULL,
  `scope` varchar(16) COLLATE utf8mb4_bin NOT NULL,
  `revision` bigint NOT NULL,
  `cursor_value` json NOT NULL,
  `batch_hash` binary(32) NOT NULL,
  PRIMARY KEY (`catalog`,`media`,`scope`),
  CONSTRAINT `storage_recovery_cursor_catalog` FOREIGN KEY (`catalog`) REFERENCES `storage_recovery_catalogs` (`id`) ON DELETE CASCADE,
  CONSTRAINT `storage_recovery_cursor_hash` CHECK ((length(`batch_hash`) = 32)),
  CONSTRAINT `storage_recovery_cursor_revision` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_recovery_entries` (
  `catalog` binary(16) NOT NULL,
  `category` smallint NOT NULL,
  `owner_id` binary(16) NOT NULL,
  `id` binary(16) NOT NULL,
  `position` bigint NOT NULL,
  `content_hash` binary(32) NOT NULL,
  `encoded_bytes` int NOT NULL,
  `content` json NOT NULL,
  PRIMARY KEY (`catalog`,`category`,`id`,`position`),
  KEY `storage_recovery_entry_owner` (`catalog`,`category`,`owner_id`,`id`,`position`),
  CONSTRAINT `storage_recovery_entry_catalog` FOREIGN KEY (`catalog`) REFERENCES `storage_recovery_catalogs` (`id`) ON DELETE CASCADE,
  CONSTRAINT `storage_recovery_entry_category` CHECK ((`category` between 0 and 6)),
  CONSTRAINT `storage_recovery_entry_hash` CHECK ((length(`content_hash`) = 32)),
  CONSTRAINT `storage_recovery_entry_position` CHECK ((`position` >= 0)),
  CONSTRAINT `storage_recovery_entry_size` CHECK ((`encoded_bytes` between 1 and 8388608))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_recovery_files` (
  `catalog` binary(16) NOT NULL,
  `operation` binary(16) NOT NULL,
  `path_hash` binary(32) NOT NULL,
  `path` varchar(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `publication_revision` bigint NOT NULL,
  `through_sequence` bigint NOT NULL,
  `retired` tinyint(1) NOT NULL DEFAULT '0',
  `part` json NOT NULL,
  `decoded` json DEFAULT NULL,
  PRIMARY KEY (`catalog`,`operation`),
  KEY `storage_recovery_file_path` (`catalog`,`path_hash`,`publication_revision`),
  CONSTRAINT `storage_recovery_file_catalog` FOREIGN KEY (`catalog`) REFERENCES `storage_recovery_catalogs` (`id`) ON DELETE CASCADE,
  CONSTRAINT `storage_recovery_file_hash` CHECK ((length(`path_hash`) = 32)),
  CONSTRAINT `storage_recovery_file_revision` CHECK ((`publication_revision` > 0)),
  CONSTRAINT `storage_recovery_file_sequence` CHECK ((`through_sequence` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_recovery_objects` (
  `catalog` binary(16) NOT NULL,
  `path_hash` binary(32) NOT NULL,
  `path` text COLLATE utf8mb4_bin NOT NULL,
  `revision` bigint NOT NULL,
  `published` tinyint(1) NOT NULL,
  `intent` json NOT NULL,
  PRIMARY KEY (`catalog`,`path_hash`),
  CONSTRAINT `storage_recovery_object_catalog` FOREIGN KEY (`catalog`) REFERENCES `storage_recovery_catalogs` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_recovery_shards` (
  `catalog` binary(16) NOT NULL,
  `operation` binary(16) NOT NULL,
  `sequence` bigint NOT NULL,
  `copy_index` smallint NOT NULL,
  `shard_index` smallint NOT NULL,
  `receipt` json NOT NULL,
  PRIMARY KEY (`catalog`,`operation`,`sequence`,`shard_index`,`copy_index`),
  CONSTRAINT `storage_recovery_shard_catalog` FOREIGN KEY (`catalog`) REFERENCES `storage_recovery_catalogs` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_repairs` (
  `id` binary(16) NOT NULL,
  `operation` binary(16) NOT NULL,
  `sequence` bigint NOT NULL,
  `original_receipt` json NOT NULL,
  `candidate_id` binary(16) DEFAULT NULL,
  `candidate` json DEFAULT NULL,
  `state` varchar(16) COLLATE utf8mb4_bin NOT NULL DEFAULT 'queued',
  `original_removed` tinyint(1) NOT NULL DEFAULT '0',
  `candidate_removed` tinyint(1) NOT NULL DEFAULT '0',
  `protected_until` bigint NOT NULL DEFAULT '0',
  `collecting` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  KEY `storage_repair_operation` (`operation`,`state`,`id`),
  CONSTRAINT `storage_repair_payload` FOREIGN KEY (`operation`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_repair_state` CHECK ((`state` in (_utf8mb4'queued',_utf8mb4'healthy',_utf8mb4'writing',_utf8mb4'installed'))),
  CONSTRAINT `storage_repairs_chk_1` CHECK ((`protected_until` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_reservations` (
  `operation` binary(16) NOT NULL,
  `media_id` binary(16) NOT NULL,
  `cluster_id` binary(16) NOT NULL,
  `bytes` bigint NOT NULL,
  `accounting_boot` binary(16) DEFAULT NULL,
  `accounting_revision` bigint NOT NULL DEFAULT '0',
  `complete` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`operation`,`media_id`),
  KEY `storage_reservation_totals` (`cluster_id`,`media_id`),
  KEY `storage_reservation_settlement` (`media_id`,`complete`,`accounting_boot`,`accounting_revision`),
  CONSTRAINT `storage_reservation_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`),
  CONSTRAINT `storage_reservation_payload` FOREIGN KEY (`operation`) REFERENCES `storage_payloads` (`operation`),
  CONSTRAINT `storage_reservations_chk_1` CHECK ((`bytes` > 0)),
  CONSTRAINT `storage_reservations_chk_2` CHECK ((`accounting_revision` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storage_run_snapshots` (
  `run_id` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `snapshot_id` binary(16) NOT NULL,
  PRIMARY KEY (`run_id`,`storage_id`),
  CONSTRAINT `storage_run_snapshot_job` FOREIGN KEY (`run_id`) REFERENCES `storage_cluster_runs` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `storages` (
  `id` binary(16) NOT NULL,
  `name` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `type` varchar(5) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `path` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `endpoint_url` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `remote_bucket_name` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `region` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `prefix` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT (_utf8mb4''),
  `access_key_encrypted` blob,
  `secret_key_encrypted` blob,
  `identity_marker` json NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT '1',
  `block_key_id` binary(16) DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `cluster_id` binary(16) DEFAULT NULL,
  `gc_next_kind` smallint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `name` (`name`),
  KEY `storages_key` (`block_key_id`),
  KEY `storages_cluster` (`cluster_id`),
  CONSTRAINT `storages_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `storage_clusters` (`id`),
  CONSTRAINT `storages_key` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `storages_connection` CHECK ((((`type` = _ascii'local') and (`cluster_id` is null) and (`path` is not null) and (`endpoint_url` is null) and (`remote_bucket_name` is null) and (`region` is null) and (`access_key_encrypted` is null) and (`secret_key_encrypted` is null)) or ((`type` = _ascii's3') and (`cluster_id` is null) and (`path` is null) and (`endpoint_url` is not null) and (`remote_bucket_name` is not null) and (`region` is not null) and (`access_key_encrypted` is not null) and (`secret_key_encrypted` is not null)) or ((`type` = _ascii'mokyu') and (`cluster_id` is not null) and (`path` is null) and (`endpoint_url` is null) and (`remote_bucket_name` is null) and (`region` is null) and (`access_key_encrypted` is null) and (`secret_key_encrypted` is null) and (`prefix` = _utf8mb4'')))),
  CONSTRAINT `storages_name` CHECK ((length(`name`) between 1 and 128)),
  CONSTRAINT `storages_type` CHECK ((`type` in (_ascii'local',_ascii's3',_ascii'mokyu')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `streams` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `stream_type` varchar(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `state` varchar(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `size` bigint NOT NULL DEFAULT '0',
  `etag` varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `metadata` json NOT NULL DEFAULT (json_object()),
  `public_read` tinyint(1) NOT NULL DEFAULT '0',
  `checksums` json NOT NULL DEFAULT (json_object()),
  `upload_cache_bypass` tinyint(1) NOT NULL DEFAULT '0',
  `write_authorization` json NOT NULL,
  `owner_task_id` binary(16) DEFAULT NULL,
  `owner_execution_token` binary(16) DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `touched_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `http_compression` json NOT NULL DEFAULT (json_object()),
  `payload_type` varchar(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'chunks',
  `payload_revision` bigint NOT NULL DEFAULT '1',
  `publication_id` binary(16) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `streams_owner` (`owner_task_id`),
  KEY `streams_cleanup` (`state`,`touched_at`,`id`),
  KEY `streams_writing` (`bucket_id`,`object_key`,`state`),
  KEY `streams_publication` (`publication_id`),
  CONSTRAINT `streams_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `streams_ibfk_1` FOREIGN KEY (`publication_id`) REFERENCES `replica_publications` (`id`),
  CONSTRAINT `streams_owner` FOREIGN KEY (`owner_task_id`) REFERENCES `tasks` (`id`) ON DELETE SET NULL,
  CONSTRAINT `streams_chk_1` CHECK ((`payload_type` in (_ascii'chunks',_ascii'raw'))),
  CONSTRAINT `streams_chk_2` CHECK ((`payload_revision` > 0)),
  CONSTRAINT `streams_key` CHECK ((length(`object_key`) between 1 and 1024)),
  CONSTRAINT `streams_size` CHECK ((`size` >= 0)),
  CONSTRAINT `streams_state` CHECK ((`state` in (_ascii'writing',_ascii'ready',_ascii'retired',_ascii'abandoned'))),
  CONSTRAINT `streams_type` CHECK ((`stream_type` in (_ascii'object',_ascii'part')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `tasks` (
  `id` binary(16) NOT NULL,
  `task_type` varchar(17) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `bucket_id` binary(16) DEFAULT NULL,
  `state` varchar(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `progress_cursor` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `processed` bigint NOT NULL DEFAULT '0',
  `detail` json NOT NULL DEFAULT (json_object()),
  `policy` varchar(17) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (coalesce(nullif((cast(json_unquote(json_extract(`detail`,_utf8mb4'$.policy')) as char charset ascii) collate ascii_bin),_ascii'null'),`task_type`)) VIRTUAL,
  `error` text /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */,
  `created_by_label` varchar(64) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT 'Unknown',
  `source` varchar(16) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT 'unknown',
  `execution_token` binary(16) DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `started_at` datetime(6) DEFAULT NULL,
  `source_node` binary(16) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `tasks_bucket` (`bucket_id`),
  KEY `tasks_work` (`state`,`updated_at`,`id`),
  KEY `tasks_list` (`created_at` DESC,`id` DESC),
  KEY `tasks_state_list` (`state`,`created_at` DESC,`id` DESC),
  KEY `tasks_source_node` (`source_node`,`state`,`task_type`),
  KEY `tasks_policy_recent` (`policy`,`created_at` DESC,`id` DESC),
  CONSTRAINT `tasks_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE SET NULL,
  CONSTRAINT `tasks_processed` CHECK ((`processed` >= 0)),
  CONSTRAINT `tasks_state` CHECK ((`state` in (_ascii'queued',_ascii'running',_ascii'paused',_ascii'completed',_ascii'failed'))),
  CONSTRAINT `tasks_type` CHECK ((`task_type` in (_ascii'purge',_ascii'sweep',_ascii'integrity',_ascii'pack',_ascii'unpack',_ascii'upload',_ascii'cache_flush',_ascii'gc',_ascii'cleanup',_ascii'storage_migration',_ascii'rewrite',_ascii'usage')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `tier_locations` (
  `unit` smallint NOT NULL,
  `physical_id` binary(16) NOT NULL,
  `home_storage` binary(16) NOT NULL,
  `storage_id` binary(16) NOT NULL,
  `address` binary(16) NOT NULL,
  `generation` bigint NOT NULL,
  `material` json NOT NULL,
  `block_key_id` binary(16) DEFAULT NULL,
  `stored_bytes` bigint NOT NULL,
  `activated_at` bigint NOT NULL,
  `pressure_seconds` bigint NOT NULL,
  `pressure_since` bigint NOT NULL DEFAULT '0',
  `origin_reads` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`unit`,`physical_id`),
  UNIQUE KEY `address` (`address`),
  KEY `home_storage` (`home_storage`),
  KEY `block_key_id` (`block_key_id`),
  KEY `tier_locations_storage` (`storage_id`,`unit`,`physical_id`),
  CONSTRAINT `tier_locations_ibfk_1` FOREIGN KEY (`home_storage`) REFERENCES `storages` (`id`),
  CONSTRAINT `tier_locations_ibfk_2` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `tier_locations_ibfk_3` FOREIGN KEY (`block_key_id`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `tier_location_generation` CHECK ((`generation` > 0)),
  CONSTRAINT `tier_location_pressure` CHECK (((`pressure_seconds` > 0) and (`origin_reads` >= 0))),
  CONSTRAINT `tier_location_size` CHECK ((`stored_bytes` >= 0)),
  CONSTRAINT `tier_location_unit` CHECK ((`unit` between 0 and 2))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `tier_moves` (
  `id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `unit` smallint NOT NULL,
  `physical_id` binary(16) NOT NULL,
  `policy_revision` bigint NOT NULL,
  `source_generation` bigint NOT NULL,
  `source_storage` binary(16) NOT NULL,
  `source_address` binary(16) NOT NULL,
  `source_material` json NOT NULL,
  `source_stamp` binary(32) NOT NULL,
  `source_key` binary(16) DEFAULT NULL,
  `source_bytes` bigint NOT NULL,
  `target_storage` binary(16) NOT NULL,
  `target_address` binary(16) NOT NULL,
  `target_material` json DEFAULT NULL,
  `target_key` binary(16) DEFAULT NULL,
  `target_bytes` bigint DEFAULT NULL,
  `receipt` binary(32) DEFAULT NULL,
  `checkpoint` json DEFAULT NULL,
  `phase` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `queued_at` bigint NOT NULL,
  `retire_after` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `target_address` (`target_address`),
  UNIQUE KEY `unit` (`unit`,`physical_id`),
  KEY `source_storage` (`source_storage`),
  KEY `target_storage` (`target_storage`),
  KEY `source_key` (`source_key`),
  KEY `target_key` (`target_key`),
  KEY `tier_moves_owner` (`bucket_id`,`phase`,`id`),
  KEY `tier_moves_source` (`source_address`,`phase`),
  CONSTRAINT `tier_moves_ibfk_1` FOREIGN KEY (`id`) REFERENCES `tasks` (`id`),
  CONSTRAINT `tier_moves_ibfk_2` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `tier_moves_ibfk_3` FOREIGN KEY (`source_storage`) REFERENCES `storages` (`id`),
  CONSTRAINT `tier_moves_ibfk_4` FOREIGN KEY (`target_storage`) REFERENCES `storages` (`id`),
  CONSTRAINT `tier_moves_ibfk_5` FOREIGN KEY (`source_key`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `tier_moves_ibfk_6` FOREIGN KEY (`target_key`) REFERENCES `managed_keys` (`id`),
  CONSTRAINT `tier_move_distinct` CHECK (((`source_storage` <> `target_storage`) and (`source_address` <> `target_address`))),
  CONSTRAINT `tier_move_generation` CHECK (((`source_generation` >= 0) and (`policy_revision` > 0))),
  CONSTRAINT `tier_move_phase` CHECK ((`phase` in (_utf8mb4'copying',_utf8mb4'verified',_utf8mb4'retiring',_utf8mb4'discarding'))),
  CONSTRAINT `tier_move_size` CHECK (((`source_bytes` >= 0) and ((`target_bytes` is null) or (`target_bytes` >= 0)))),
  CONSTRAINT `tier_move_unit` CHECK ((`unit` between 0 and 2))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `tier_scans` (
  `bucket_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `unit` smallint NOT NULL,
  `after_id` binary(16) NOT NULL,
  `next_scan` bigint NOT NULL,
  PRIMARY KEY (`bucket_id`),
  KEY `tier_scans_due` (`next_scan`,`bucket_id`),
  CONSTRAINT `tier_scans_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `tier_scan_revision` CHECK ((`revision` > 0)),
  CONSTRAINT `tier_scan_unit` CHECK ((`unit` between 0 and 2))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `time_restore_items` (
  `plan_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `target_key` varbinary(1024) NOT NULL,
  `source_stream` bigint DEFAULT NULL,
  `target_changed` tinyint(1) NOT NULL DEFAULT '0',
  `expected_stream` bigint DEFAULT NULL,
  `item_state` varchar(120) COLLATE utf8mb4_bin NOT NULL,
  `failed_attempts` int NOT NULL DEFAULT '0',
  `failure_code` varchar(32) COLLATE utf8mb4_bin DEFAULT NULL,
  PRIMARY KEY (`plan_id`,`object_key`),
  KEY `time_item_stream` (`source_stream`),
  KEY `time_item_target` (`target_key`,`plan_id`),
  KEY `time_item_next` (`plan_id`,`failed_attempts`,`item_state`,`object_key`),
  CONSTRAINT `time_restore_items_ibfk_1` FOREIGN KEY (`plan_id`) REFERENCES `time_restore_plans` (`id`) ON DELETE CASCADE,
  CONSTRAINT `time_restore_items_ibfk_2` FOREIGN KEY (`source_stream`) REFERENCES `streams` (`id`),
  CONSTRAINT `time_restore_items_chk_1` CHECK ((`item_state` in (_utf8mb4'add',_utf8mb4'replace',_utf8mb4'remove',_utf8mb4'skip',_utf8mb4'missing',_utf8mb4'done',_utf8mb4'conflict')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `time_restore_plans` (
  `id` binary(16) NOT NULL,
  `source_bucket` binary(16) NOT NULL,
  `target_bucket` binary(16) NOT NULL,
  `worker_token` binary(16) DEFAULT NULL,
  `lease_until_us` bigint NOT NULL DEFAULT '0',
  `request_json` text COLLATE utf8mb4_bin NOT NULL,
  `owner_json` text COLLATE utf8mb4_bin NOT NULL,
  `digest` varchar(120) COLLATE utf8mb4_bin NOT NULL,
  `cut_seq` bigint NOT NULL,
  `at_us` bigint NOT NULL,
  `expires_us` bigint NOT NULL,
  `phase` varchar(120) COLLATE utf8mb4_bin NOT NULL,
  PRIMARY KEY (`id`),
  KEY `source_bucket` (`source_bucket`),
  KEY `time_plan_expiry` (`phase`,`expires_us`),
  KEY `time_plan_target` (`target_bucket`,`phase`,`id`),
  CONSTRAINT `time_restore_plans_ibfk_1` FOREIGN KEY (`source_bucket`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `time_restore_plans_ibfk_2` FOREIGN KEY (`target_bucket`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `time_restore_plans_chk_1` CHECK ((`phase` in (_utf8mb4'preview',_utf8mb4'running',_utf8mb4'done',_utf8mb4'expired')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `time_retained_streams` (
  `bucket_id` binary(16) NOT NULL,
  `stream_id` bigint NOT NULL,
  `bytes` bigint NOT NULL,
  PRIMARY KEY (`bucket_id`,`stream_id`),
  KEY `stream_id` (`stream_id`),
  CONSTRAINT `time_retained_streams_ibfk_1` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `time_retained_streams_ibfk_2` FOREIGN KEY (`stream_id`) REFERENCES `streams` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `token_bucket_grants` (
  `token_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `actions` smallint unsigned NOT NULL,
  PRIMARY KEY (`token_id`,`bucket_id`),
  KEY `token_grants_bucket` (`bucket_id`),
  CONSTRAINT `token_grants_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `token_grants_token` FOREIGN KEY (`token_id`) REFERENCES `api_tokens` (`id`) ON DELETE CASCADE,
  CONSTRAINT `token_grants_actions` CHECK ((`actions` between 0 and 2047))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `token_external_grants` (
  `token_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `actions` smallint unsigned NOT NULL,
  PRIMARY KEY (`token_id`,`bucket_id`),
  KEY `token_external_bucket` (`bucket_id`),
  CONSTRAINT `token_external_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `external_buckets` (`id`) ON DELETE CASCADE,
  CONSTRAINT `token_external_token` FOREIGN KEY (`token_id`) REFERENCES `api_tokens` (`id`) ON DELETE CASCADE,
  CONSTRAINT `token_external_actions` CHECK ((`actions` <= 31))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_changes` (
  `task_id` binary(16) NOT NULL,
  `object_key` varchar(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `key_hash` binary(32) GENERATED ALWAYS AS (unhex(sha2(cast(`object_key` as char charset binary),256))) STORED,
  `source_version` bigint DEFAULT NULL,
  `snapshot` json DEFAULT NULL,
  `revision` bigint NOT NULL DEFAULT '1',
  `reconcile` tinyint(1) NOT NULL DEFAULT '0',
  `object_key_bytes` varbinary(1024) GENERATED ALWAYS AS (cast(`object_key` as char charset binary)) VIRTUAL,
  UNIQUE KEY `task_id` (`task_id`,`key_hash`),
  KEY `transfer_changes_source` (`source_version`),
  KEY `transfer_changes_key_order` (`task_id`,`object_key_bytes`),
  CONSTRAINT `transfer_changes_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `transfer_subscriptions` (`task_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_changes_ibfk_2` FOREIGN KEY (`source_version`) REFERENCES `streams` (`id`),
  CONSTRAINT `transfer_changes_chk_1` CHECK ((`revision` > 0)),
  CONSTRAINT `transfer_changes_chk_2` CHECK ((length(`object_key`) between 1 and 1024)),
  CONSTRAINT `transfer_changes_chk_3` CHECK (((`source_version` is null) = (`snapshot` is null)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_connections` (
  `task_id` binary(16) NOT NULL,
  `external_id` binary(16) NOT NULL,
  `revision` bigint NOT NULL,
  `encrypted` blob NOT NULL,
  PRIMARY KEY (`task_id`,`external_id`),
  KEY `transfer_connections_external` (`external_id`),
  CONSTRAINT `transfer_connections_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `transfer_runs` (`task_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_connections_ibfk_2` FOREIGN KEY (`external_id`) REFERENCES `external_buckets` (`id`),
  CONSTRAINT `transfer_connections_chk_1` CHECK ((`revision` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_external_items` (
  `item_id` bigint NOT NULL,
  `state` json NOT NULL,
  PRIMARY KEY (`item_id`),
  CONSTRAINT `transfer_external_items_ibfk_1` FOREIGN KEY (`item_id`) REFERENCES `transfer_items` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_external_parts` (
  `item_id` bigint NOT NULL,
  `part_number` int NOT NULL,
  `size_bytes` bigint NOT NULL,
  `etag` varchar(4096) COLLATE utf8mb4_bin NOT NULL,
  `digest` binary(32) NOT NULL,
  PRIMARY KEY (`item_id`,`part_number`),
  CONSTRAINT `transfer_external_parts_ibfk_1` FOREIGN KEY (`item_id`) REFERENCES `transfer_external_items` (`item_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_external_parts_chk_1` CHECK ((`part_number` between 1 and 10000)),
  CONSTRAINT `transfer_external_parts_chk_2` CHECK (((`size_bytes` >= 0) and (`size_bytes` <= 5368709120))),
  CONSTRAINT `transfer_external_parts_chk_3` CHECK ((length(`digest`) = 32))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_imports` (
  `item_id` bigint NOT NULL,
  `part_stream` bigint DEFAULT NULL,
  `node_id` binary(16) DEFAULT NULL,
  `operation_id` binary(16) DEFAULT NULL,
  PRIMARY KEY (`item_id`),
  KEY `transfer_imports_part` (`part_stream`),
  CONSTRAINT `transfer_imports_ibfk_1` FOREIGN KEY (`item_id`) REFERENCES `transfer_items` (`id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_imports_ibfk_2` FOREIGN KEY (`part_stream`) REFERENCES `streams` (`id`),
  CONSTRAINT `transfer_imports_chk_1` CHECK (((`node_id` is null) = (`operation_id` is null)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_items` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `task_id` binary(16) NOT NULL,
  `source_key` varchar(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `target_key` varchar(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `source_version` bigint DEFAULT NULL,
  `source_pin` bigint DEFAULT NULL,
  `target_version` bigint DEFAULT NULL,
  `candidate` bigint DEFAULT NULL,
  `output_version` bigint DEFAULT NULL,
  `snapshot` json NOT NULL,
  `state` varchar(24) COLLATE utf8mb4_bin NOT NULL DEFAULT 'planning',
  `position_bytes` bigint NOT NULL DEFAULT '0',
  `error` varchar(24) COLLATE utf8mb4_bin DEFAULT NULL,
  `reuse_target` tinyint(1) NOT NULL DEFAULT '0',
  `source_key_hash` binary(32) GENERATED ALWAYS AS (unhex(sha2(cast(`source_key` as char charset binary),256))) STORED,
  `confirmation` json DEFAULT NULL,
  `source_key_bytes` varbinary(1024) GENERATED ALWAYS AS (cast(`source_key` as char charset binary)) VIRTUAL,
  PRIMARY KEY (`id`),
  KEY `transfer_items_work` (`task_id`,`state`,`id`),
  KEY `transfer_items_source_pin` (`source_pin`),
  KEY `transfer_items_candidate` (`candidate`),
  KEY `transfer_items_receipt` (`source_version`,`output_version`,`state`),
  KEY `transfer_items_source_key` (`task_id`,`source_key_hash`),
  KEY `transfer_items_key_order` (`task_id`,`source_key_bytes`),
  CONSTRAINT `transfer_items_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `transfer_runs` (`task_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_items_ibfk_2` FOREIGN KEY (`source_pin`) REFERENCES `streams` (`id`),
  CONSTRAINT `transfer_items_ibfk_3` FOREIGN KEY (`candidate`) REFERENCES `streams` (`id`),
  CONSTRAINT `transfer_items_chk_1` CHECK ((`position_bytes` >= 0)),
  CONSTRAINT `transfer_items_chk_2` CHECK ((`state` in (_utf8mb4'planning',_utf8mb4'planned',_utf8mb4'copying',_utf8mb4'completed',_utf8mb4'skipped',_utf8mb4'conflict',_utf8mb4'cancelled')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_members` (
  `unit_id` bigint NOT NULL,
  `task_id` binary(16) NOT NULL,
  `source_chunk` bigint NOT NULL,
  `source_offset` bigint NOT NULL,
  `length` int NOT NULL,
  `decoded_offset` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`task_id`,`source_chunk`),
  UNIQUE KEY `unit_id` (`unit_id`,`source_offset`),
  KEY `transfer_members_chunk` (`source_chunk`),
  CONSTRAINT `transfer_members_ibfk_1` FOREIGN KEY (`unit_id`) REFERENCES `transfer_sources` (`id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_members_ibfk_2` FOREIGN KEY (`task_id`) REFERENCES `transfer_runs` (`task_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_members_ibfk_3` FOREIGN KEY (`source_chunk`) REFERENCES `chunks` (`id`),
  CONSTRAINT `transfer_members_chk_1` CHECK ((`source_offset` >= 0)),
  CONSTRAINT `transfer_members_chk_2` CHECK ((`length` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_parts` (
  `unit_id` bigint NOT NULL,
  `number` int NOT NULL,
  `source_offset` bigint NOT NULL,
  `length` bigint NOT NULL,
  `digest` binary(16) NOT NULL,
  `etag` text COLLATE utf8mb4_bin,
  PRIMARY KEY (`unit_id`,`number`),
  CONSTRAINT `transfer_parts_ibfk_1` FOREIGN KEY (`unit_id`) REFERENCES `transfer_sources` (`id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_parts_chk_1` CHECK ((`number` between 1 and 10000)),
  CONSTRAINT `transfer_parts_chk_2` CHECK ((`source_offset` >= 0)),
  CONSTRAINT `transfer_parts_chk_3` CHECK ((`length` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_runs` (
  `task_id` binary(16) NOT NULL,
  `created_by` binary(16) DEFAULT NULL,
  `options` json NOT NULL,
  `authority` json NOT NULL,
  `storage_id` binary(16) DEFAULT NULL,
  `profile_revision` bigint DEFAULT NULL,
  `generation` bigint NOT NULL DEFAULT '1',
  `phase` varchar(24) COLLATE utf8mb4_bin NOT NULL DEFAULT 'scan',
  `cursor_key` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
  `progress` json NOT NULL,
  `source_storage_id` binary(16) DEFAULT NULL,
  `scanned` tinyint(1) NOT NULL DEFAULT '0',
  `captured` tinyint(1) NOT NULL DEFAULT '0',
  `sealed` tinyint(1) NOT NULL DEFAULT '0',
  `scan_end` varchar(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,
  `redundancy_id` binary(16) DEFAULT NULL,
  PRIMARY KEY (`task_id`),
  KEY `transfer_runs_creator` (`created_by`,`task_id`),
  CONSTRAINT `transfer_runs_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `tasks` (`id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_runs_chk_1` CHECK ((`generation` > 0)),
  CONSTRAINT `transfer_runs_chk_2` CHECK ((`phase` in (_utf8mb4'scan',_utf8mb4'plan',_utf8mb4'verify',_utf8mb4'publish',_utf8mb4'cancel',_utf8mb4'complete',_utf8mb4'cancelled'))),
  CONSTRAINT `transfer_runs_chk_3` CHECK (((`redundancy_id` is null) or (`redundancy_id` = `task_id`)))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_sources` (
  `task_id` binary(16) NOT NULL,
  `source_type` varchar(24) COLLATE utf8mb4_bin NOT NULL,
  `source_id` bigint NOT NULL,
  `generation` bigint NOT NULL DEFAULT '0',
  `snapshot` json DEFAULT NULL,
  `id` bigint NOT NULL AUTO_INCREMENT,
  `input` json DEFAULT NULL,
  `output` json DEFAULT NULL,
  `candidate` bigint DEFAULT NULL,
  `state` varchar(24) COLLATE utf8mb4_bin NOT NULL DEFAULT 'selected',
  `scanned_bytes` bigint NOT NULL DEFAULT '0',
  `written_bytes` bigint NOT NULL DEFAULT '0',
  `checksum` json DEFAULT NULL,
  `upload_id` text COLLATE utf8mb4_bin,
  `source_encoding` bigint DEFAULT NULL,
  `source_pack` bigint DEFAULT NULL,
  `source_raw` bigint DEFAULT NULL,
  `batch_no` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`task_id`,`source_type`,`source_id`,`batch_no`),
  UNIQUE KEY `id` (`id`),
  KEY `transfer_sources_protection` (`source_type`,`source_id`,`task_id`),
  KEY `transfer_sources_candidate` (`candidate`),
  KEY `transfer_sources_encoding` (`source_encoding`),
  KEY `transfer_sources_pack` (`source_pack`),
  KEY `transfer_sources_raw` (`source_raw`),
  KEY `transfer_sources_work` (`task_id`,`state`,`source_type`,`source_id`,`batch_no`),
  CONSTRAINT `transfer_sources_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `transfer_runs` (`task_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_sources_ibfk_2` FOREIGN KEY (`candidate`) REFERENCES `streams` (`id`),
  CONSTRAINT `transfer_sources_ibfk_3` FOREIGN KEY (`source_encoding`) REFERENCES `chunk_encodings` (`encoding_id`),
  CONSTRAINT `transfer_sources_ibfk_4` FOREIGN KEY (`source_pack`) REFERENCES `packs` (`id`),
  CONSTRAINT `transfer_sources_ibfk_5` FOREIGN KEY (`source_raw`) REFERENCES `raw_sources` (`id`),
  CONSTRAINT `transfer_sources_chk_1` CHECK ((`source_type` in (_utf8mb4'raw',_utf8mb4'chunk',_utf8mb4'pack'))),
  CONSTRAINT `transfer_sources_chk_2` CHECK ((`generation` >= 0)),
  CONSTRAINT `transfer_sources_chk_3` CHECK ((`state` in (_utf8mb4'selected',_utf8mb4'scanning',_utf8mb4'copying',_utf8mb4'verifying',_utf8mb4'ready'))),
  CONSTRAINT `transfer_sources_chk_4` CHECK ((`scanned_bytes` >= 0)),
  CONSTRAINT `transfer_sources_chk_5` CHECK ((`written_bytes` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_spans` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `unit_id` bigint NOT NULL,
  `source_offset` bigint NOT NULL,
  `length` int NOT NULL,
  `hash` binary(32) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `unit_id` (`unit_id`,`source_offset`),
  CONSTRAINT `transfer_spans_ibfk_1` FOREIGN KEY (`unit_id`) REFERENCES `transfer_sources` (`id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_spans_chk_1` CHECK ((`source_offset` >= 0)),
  CONSTRAINT `transfer_spans_chk_2` CHECK ((`length` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `transfer_subscriptions` (
  `task_id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `scope` json NOT NULL,
  `active` tinyint(1) NOT NULL DEFAULT '1',
  PRIMARY KEY (`task_id`),
  KEY `transfer_subscriptions_bucket` (`bucket_id`,`active`),
  CONSTRAINT `transfer_subscriptions_ibfk_1` FOREIGN KEY (`task_id`) REFERENCES `transfer_runs` (`task_id`) ON DELETE CASCADE,
  CONSTRAINT `transfer_subscriptions_ibfk_2` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `upload_staging` (
  `upload_id` binary(16) NOT NULL,
  `storage_id` binary(16) DEFAULT NULL,
  `policy_revision` bigint NOT NULL,
  `tail_upload` varchar(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `tail_wait_seconds` bigint NOT NULL,
  PRIMARY KEY (`upload_id`),
  KEY `upload_staging_storage` (`storage_id`),
  CONSTRAINT `upload_staging_ibfk_1` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE CASCADE,
  CONSTRAINT `upload_staging_ibfk_2` FOREIGN KEY (`storage_id`) REFERENCES `storages` (`id`),
  CONSTRAINT `upload_staging_chk_1` CHECK ((`policy_revision` > 0)),
  CONSTRAINT `upload_staging_chk_2` CHECK ((`tail_upload` in (_utf8mb4'immediate',_utf8mb4'on_demand_timeout',_utf8mb4'on_demand'))),
  CONSTRAINT `upload_staging_chk_3` CHECK ((`tail_wait_seconds` > 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `uploads` (
  `id` binary(16) NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  `object_key` varbinary(1024) NOT NULL,
  `access_key` varchar(128) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `state` varchar(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'active',
  `metadata` json NOT NULL DEFAULT (json_object()),
  `public_read` tinyint(1) NOT NULL DEFAULT '0',
  `checksum_algorithm` varchar(16) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `checksum_type` varchar(16) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `manifest_hash` varchar(128) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `result` json DEFAULT NULL,
  `output_stream` bigint DEFAULT NULL,
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `touched_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `durable_at` datetime(6) DEFAULT NULL,
  `completion_token` binary(16) DEFAULT NULL,
  `completion_expires_at` datetime(6) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `uploads_listing` (`bucket_id`,`object_key`,`id`),
  KEY `uploads_cleanup` (`state`,`touched_at`,`id`),
  KEY `uploads_output` (`output_stream`),
  CONSTRAINT `uploads_bucket` FOREIGN KEY (`bucket_id`) REFERENCES `buckets` (`id`),
  CONSTRAINT `uploads_output` FOREIGN KEY (`output_stream`) REFERENCES `streams` (`id`),
  CONSTRAINT `uploads_key` CHECK ((length(`object_key`) between 1 and 1024)),
  CONSTRAINT `uploads_state` CHECK ((`state` in (_ascii'active',_ascii'completing',_ascii'completed',_ascii'aborted')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `usage_buckets` (
  `scope_id` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `bucket_id` binary(16) NOT NULL,
  PRIMARY KEY (`scope_id`,`bucket_id`),
  CONSTRAINT `usage_buckets_scope` FOREIGN KEY (`scope_id`) REFERENCES `usage_summary` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `usage_history` (
  `scope_id` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `snapshot_at` datetime(6) NOT NULL,
  `data` json NOT NULL,
  PRIMARY KEY (`scope_id`,`snapshot_at`),
  KEY `usage_history_expiry` (`snapshot_at`),
  CONSTRAINT `usage_history_scope` FOREIGN KEY (`scope_id`) REFERENCES `usage_summary` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `usage_summary` (
  `id` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `requested_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `as_of` datetime(6) DEFAULT NULL,
  `data` json DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `usage_requested` (`requested_at`,`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `web_uploads` (
  `upload_id` binary(16) NOT NULL,
  `user_id` binary(16) DEFAULT NULL,
  `client_id` binary(16) NOT NULL,
  `request_hash` binary(32) NOT NULL,
  `file_name` varchar(1024) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `expected_size` bigint NOT NULL,
  `part_size` bigint NOT NULL,
  `modified_at` bigint DEFAULT NULL,
  `expected_stream_id` bigint DEFAULT NULL,
  PRIMARY KEY (`upload_id`),
  UNIQUE KEY `web_uploads_client` (`user_id`,`client_id`),
  CONSTRAINT `web_uploads_upload` FOREIGN KEY (`upload_id`) REFERENCES `uploads` (`id`) ON DELETE CASCADE,
  CONSTRAINT `web_uploads_user` FOREIGN KEY (`user_id`) REFERENCES `web_users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `web_uploads_modified` CHECK (((`modified_at` is null) or (`modified_at` >= 0))),
  CONSTRAINT `web_uploads_name` CHECK ((length(`file_name`) between 1 and 1024)),
  CONSTRAINT `web_uploads_part_size` CHECK ((`part_size` between 5242880 and 5368709120)),
  CONSTRAINT `web_uploads_size` CHECK ((`expected_size` between 0 and 53687091200000))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

CREATE TABLE `web_users` (
  `id` binary(16) NOT NULL,
  `username` varchar(64) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL,
  `password_hash` varchar(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT '1',
  `created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  `display_name` varchar(240) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT '',
  `locale` varchar(5) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `theme` varchar(5) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
  `avatar_email` varchar(320) /*!80000 COLLATE utf8mb4_0900_bin */ /*M!100603 COLLATE utf8mb4_nopad_bin */ NOT NULL DEFAULT '',
  `avatar_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `auth_revision` bigint NOT NULL DEFAULT '0',
  `role` varchar(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'member',
  `authorization_revision` bigint NOT NULL DEFAULT '0',
  `must_change_password` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `username` (`username`),
  CONSTRAINT `web_users_avatar_email` CHECK ((length(`avatar_email`) <= 320)),
  CONSTRAINT `web_users_display_name` CHECK ((length(`display_name`) <= 240)),
  CONSTRAINT `web_users_locale` CHECK ((`locale` in (_utf8mb4'en',_utf8mb4'zh-CN',_utf8mb4'ja'))),
  CONSTRAINT `web_users_role` CHECK ((`role` in (_utf8mb4'admin',_utf8mb4'member'))),
  CONSTRAINT `web_users_theme` CHECK ((`theme` in (_utf8mb4'auto',_utf8mb4'light',_utf8mb4'dark'))),
  CONSTRAINT `web_users_username` CHECK ((length(`username`) between 1 and 64))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80000 COLLATE=utf8mb4_0900_bin */ /*M!100603 COLLATE=utf8mb4_nopad_bin */;

INSERT INTO `access_state` (`id`, `coverage_since`, `flushed_at`) VALUES ('1', CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6));
INSERT INTO `maintenance_controls` (`policy`, `paused`, `last_scheduled_at`, `updated_at`) VALUES ('cleanup', '0', CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6));
INSERT INTO `maintenance_controls` (`policy`, `paused`, `last_scheduled_at`, `updated_at`) VALUES ('gc', '0', CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6));
INSERT INTO `maintenance_controls` (`policy`, `paused`, `last_scheduled_at`, `updated_at`) VALUES ('pack', '0', CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6));
INSERT INTO `maintenance_controls` (`policy`, `paused`, `last_scheduled_at`, `updated_at`) VALUES ('reclaim', '0', CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6));
INSERT INTO `maintenance_controls` (`policy`, `paused`, `last_scheduled_at`, `updated_at`) VALUES ('repack', '0', CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6));
INSERT INTO `notice_membership` (`id`) VALUES ('1');
INSERT INTO `projects` (`id`, `name`, `description`, `builtin`, `allow_bucket_create`, `created_at`) VALUES (X'00000000000000000000000000000001', 'Default', '', '1', '0', CURRENT_TIMESTAMP(6));
INSERT INTO `quota_scopes` (`scope`, `scope_id`, `used_bytes`, `reserved_bytes`, `inflight_bytes`, `object_count`, `bucket_count`, `logical_bytes_limit`, `inflight_bytes_limit`, `bucket_count_limit`) VALUES ('project', X'00000000000000000000000000000001', '0', '0', '0', '0', '0', NULL, NULL, NULL);
INSERT INTO `redundancy_catalog` (`singleton`) VALUES ('1');
INSERT INTO `storage_cluster_lock` (`id`) VALUES ('1');
INSERT INTO `usage_summary` (`id`, `requested_at`, `as_of`, `data`) VALUES ('global', CURRENT_TIMESTAMP(6), NULL, NULL);

SET foreign_key_checks=@mokyu_schema_foreign_keys;

CREATE SQL SECURITY DEFINER VIEW `journal_protected_addresses` AS select `journal_holds`.`address` AS `address`,`journal_holds`.`unit` AS `unit` from `journal_holds` union all select `journal_snapshot_holds`.`address` AS `address`,`journal_snapshot_holds`.`unit` AS `unit` from `journal_snapshot_holds` union all select `m`.`address` AS `address`,`m`.`unit` AS `unit` from (`journal_restore_materials` `m` join `journal_recoveries` `j` on((`j`.`id` = `m`.`job`))) where (`j`.`state` not in ('completed','cancelled'));

CREATE SQL SECURITY DEFINER VIEW `user_bucket_access` AS select `m`.`user_id` AS `user_id`,`b`.`id` AS `bucket_id`,((case `m`.`role` when 'reader' then 67 when 'writer' then 479 when 'maintainer' then 2047 else 0 end) & if((`m`.`scope` = 'all'),2047,coalesce(`g`.`actions`,0))) AS `actions` from ((`project_members` `m` join `buckets` `b` on((`b`.`project_id` = `m`.`project_id`))) left join `member_bucket_grants` `g` on(((`g`.`user_id` = `m`.`user_id`) and (`g`.`bucket_id` = `b`.`id`))));

CREATE SQL SECURITY DEFINER VIEW `user_external_access` AS select `m`.`user_id` AS `user_id`,`b`.`id` AS `bucket_id`,((case `m`.`role` when 'reader' then 3 when 'writer' then 31 when 'maintainer' then 31 else 0 end) & if((`m`.`scope` = 'all'),31,coalesce(`g`.`actions`,0))) AS `actions` from ((`project_members` `m` join `external_buckets` `b` on((`b`.`project_id` = `m`.`project_id`))) left join `member_external_grants` `g` on(((`g`.`user_id` = `m`.`user_id`) and (`g`.`bucket_id` = `b`.`id`))));

CREATE SQL SECURITY DEFINER VIEW `token_bucket_access` AS select `t`.`id` AS `token_id`,`g`.`bucket_id` AS `bucket_id`,(`g`.`actions` & if((`u`.`role` = 'admin'),2047,coalesce(`a`.`actions`,0))) AS `actions` from (((`api_tokens` `t` join `web_users` `u` on((`u`.`id` = `t`.`user_id`))) join `token_bucket_grants` `g` on((`g`.`token_id` = `t`.`id`))) left join `user_bucket_access` `a` on(((`a`.`user_id` = `t`.`user_id`) and (`a`.`bucket_id` = `g`.`bucket_id`))));

CREATE SQL SECURITY DEFINER VIEW `token_external_access` AS select `t`.`id` AS `token_id`,`g`.`bucket_id` AS `bucket_id`,(`g`.`actions` & if((`u`.`role` = 'admin'),31,coalesce(`a`.`actions`,0))) AS `actions` from (((`api_tokens` `t` join `web_users` `u` on((`u`.`id` = `t`.`user_id`))) join `token_external_grants` `g` on((`g`.`token_id` = `t`.`id`))) left join `user_external_access` `a` on(((`a`.`user_id` = `t`.`user_id`) and (`a`.`bucket_id` = `g`.`bucket_id`))));

CREATE TRIGGER `buckets_change_gate` AFTER INSERT ON `buckets` FOR EACH ROW INSERT INTO bucket_change_gates(bucket_id) VALUES(NEW.id);

CREATE TRIGGER `buckets_notice_delete` AFTER DELETE ON `buckets` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'bucket',OLD.id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('bucket'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `buckets_notice_update` AFTER UPDATE ON `buckets` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'bucket',NEW.id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('bucket'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `bucket_domains_notice_delete` AFTER DELETE ON `bucket_domains` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.bucket_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'bucket',OLD.bucket_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('bucket'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `bucket_domains_notice_insert` AFTER INSERT ON `bucket_domains` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.bucket_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'bucket',NEW.bucket_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('bucket'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `bucket_domains_notice_update` AFTER UPDATE ON `bucket_domains` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.bucket_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'bucket',OLD.bucket_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('bucket'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `bucket_domains_notice_update_destination` AFTER UPDATE ON `bucket_domains` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (NOT (OLD.bucket_id<=>NEW.bucket_id)) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.bucket_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'bucket',NEW.bucket_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('bucket'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `charge_time_stream_delete` AFTER DELETE ON `time_retained_streams` FOR EACH ROW BEGIN
    UPDATE quota_scopes SET used_bytes=used_bytes-OLD.bytes WHERE (scope='bucket' AND scope_id=OLD.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=OLD.bucket_id));
END;

CREATE TRIGGER `charge_time_stream_insert` AFTER INSERT ON `time_retained_streams` FOR EACH ROW BEGIN
    UPDATE quota_scopes SET used_bytes=used_bytes+NEW.bytes WHERE (scope='bucket' AND scope_id=NEW.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=NEW.bucket_id));
END;

CREATE TRIGGER `chunk_encodings_notice_update` AFTER UPDATE ON `chunk_encodings` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND ((NOT (OLD.quarantine_code<=>NEW.quarantine_code) OR NOT (OLD.quarantine_revision<=>NEW.quarantine_revision))) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.storage_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.storage_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `encodings_owner_insert` BEFORE INSERT ON `chunk_encodings` FOR EACH ROW BEGIN
    IF NEW.owner_task IS NOT NULL AND NEW.owner_stream IS NOT NULL THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='encoding owners are exclusive';
    END IF;
END;

CREATE TRIGGER `encodings_owner_update` BEFORE UPDATE ON `chunk_encodings` FOR EACH ROW BEGIN
    IF NEW.owner_task IS NOT NULL AND NEW.owner_stream IS NOT NULL THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='encoding owners are exclusive';
    END IF;
END;

CREATE TRIGGER `journal_delete` AFTER DELETE ON `objects` FOR EACH ROW BEGIN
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

CREATE TRIGGER `journal_drop` BEFORE DELETE ON `buckets` FOR EACH ROW BEGIN
    DECLARE mode_value SMALLINT DEFAULT 0;
    SELECT journal_mode INTO mode_value FROM bucket_change_gates WHERE bucket_id=OLD.id FOR UPDATE;
    IF mode_value>0 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1,scanning=FALSE,scan_after=NULL,scan_until=NULL WHERE bucket_id=OLD.id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,generation,seq,operation)
            SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=journal_buckets.storage_id),bucket_id,generation,last_seq,'drop' FROM journal_buckets WHERE bucket_id=OLD.id;
    END IF;
END;

CREATE TRIGGER `journal_insert` AFTER INSERT ON `objects` FOR EACH ROW BEGIN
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

CREATE TRIGGER `journal_stream` AFTER UPDATE ON `streams` FOR EACH ROW BEGIN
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

CREATE TRIGGER `journal_time_insert` AFTER INSERT ON `object_time_points` FOR EACH ROW BEGIN
    DECLARE journal SMALLINT;
        SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',CONCAT('~t/',NEW.seq,'/',NEW.object_key),NEW.stream_id,s.payload_revision,JSON_OBJECT('size',COALESCE(s.size,0),'etag',COALESCE(s.etag,''),'metadata',COALESCE(JSON_EXTRACT(s.metadata,'$'),JSON_OBJECT()),'checksums',COALESCE(JSON_EXTRACT(s.checksums,'$'),JSON_OBJECT()),'payload',COALESCE(s.payload_type,'chunks'),'modified_us',NEW.seen_us,'history',JSON_OBJECT('tick',NEW.seq,'time',NEW.seen_us,'marker',CASE WHEN NEW.stream_id IS NULL THEN 1 ELSE 0 END)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id LEFT JOIN streams s ON s.id=NEW.stream_id WHERE j.bucket_id=NEW.bucket_id;
    ELSEIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id;
    END IF;
END;

CREATE TRIGGER `journal_time_remove` AFTER DELETE ON `object_time_points` FOR EACH ROW BEGIN
    DECLARE journal SMALLINT;
        SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id LOCK IN SHARE MODE;
        IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'delete',CONCAT('~t/',OLD.seq,'/',OLD.object_key),NULL,NULL,NULL,TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=OLD.bucket_id;
    ELSEIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id;
    END IF;
END;

CREATE TRIGGER `journal_update` AFTER UPDATE ON `objects` FOR EACH ROW BEGIN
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

CREATE TRIGGER `journal_version_insert` AFTER INSERT ON `object_versions` FOR EACH ROW BEGIN
    DECLARE journal SMALLINT;
        SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',CONCAT('~h/',NEW.version_id,'/',NEW.object_key),NEW.stream_id,s.payload_revision,JSON_OBJECT('size',COALESCE(s.size,0),'etag',COALESCE(s.etag,''),'metadata',COALESCE(JSON_EXTRACT(s.metadata,'$'),JSON_OBJECT()),'checksums',COALESCE(JSON_EXTRACT(s.checksums,'$'),JSON_OBJECT()),'payload',COALESCE(s.payload_type,'chunks'),'modified_us',NEW.modified_us,'history',JSON_OBJECT('order',NEW.seq,'time',NEW.modified_us,'marker',CASE WHEN NEW.stream_id IS NULL THEN 1 ELSE 0 END)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id LEFT JOIN streams s ON s.id=NEW.stream_id WHERE j.bucket_id=NEW.bucket_id;
    ELSEIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id;
    END IF;
END;

CREATE TRIGGER `journal_version_mode` AFTER UPDATE ON `buckets` FOR EACH ROW BEGIN
    DECLARE journal SMALLINT;
    IF OLD.version_mode<>NEW.version_mode THEN
        SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=NEW.id LOCK IN SHARE MODE;
        IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put','~m',NULL,NULL,JSON_OBJECT('size',0,'etag','','metadata',JSON_OBJECT(),'checksums',JSON_OBJECT(),'payload','chunks','modified_us',0,'history',JSON_OBJECT('mode',NEW.version_mode)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=NEW.id;
    ELSEIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.id;
    END IF;
    END IF;
END;

CREATE TRIGGER `journal_version_remove` AFTER DELETE ON `object_versions` FOR EACH ROW BEGIN
    DECLARE journal SMALLINT;
        SELECT journal_mode INTO journal FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id LOCK IN SHARE MODE;
        IF journal=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'delete',CONCAT('~h/',OLD.version_id,'/',OLD.object_key),NULL,NULL,NULL,TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=OLD.bucket_id;
    ELSEIF journal=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id;
    END IF;
END;

CREATE TRIGGER `nodes_directory_delete` AFTER DELETE ON `nodes` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND OLD.node_endpoint IS NOT NULL;

CREATE TRIGGER `nodes_directory_update` AFTER UPDATE ON `nodes` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND (OLD.node_endpoint IS NOT NULL OR NEW.node_endpoint IS NOT NULL) AND (NOT(BINARY OLD.node_endpoint <=> BINARY NEW.node_endpoint) OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation OR NOT(OLD.endpoint_generation <=> NEW.endpoint_generation));

CREATE TRIGGER `node_directory_handoff_delete` AFTER DELETE ON `node_handoffs` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND OLD.state='offline_ready';

CREATE TRIGGER `node_directory_handoff_insert` AFTER INSERT ON `node_handoffs` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND NEW.state='offline_ready';

CREATE TRIGGER `node_directory_handoff_update` AFTER UPDATE ON `node_handoffs` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND ((OLD.state='offline_ready')<>(NEW.state='offline_ready'));

CREATE TRIGGER `node_directory_rotation_delete` AFTER DELETE ON `node_key_rotations` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND OLD.phase='fencing';

CREATE TRIGGER `node_directory_rotation_insert` AFTER INSERT ON `node_key_rotations` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND NEW.phase='fencing';

CREATE TRIGGER `node_directory_rotation_update` AFTER UPDATE ON `node_key_rotations` FOR EACH ROW UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND ((OLD.phase='fencing')<>(NEW.phase='fencing'));

CREATE TRIGGER `objects_capture_delete` AFTER DELETE ON `objects` FOR EACH ROW BEGIN
    DECLARE readers INTEGER DEFAULT 0;
    IF OLD.stream_id IS NOT NULL THEN
        SELECT subscribers INTO readers FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id LOCK IN SHARE MODE;
        IF readers>0 THEN
            INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
                SELECT task_id,CAST(OLD.object_key AS CHAR CHARACTER SET utf8mb4),NULL,NULL FROM transfer_subscriptions
                WHERE bucket_id=OLD.bucket_id AND active AND (
                    CAST(JSON_UNQUOTE(JSON_EXTRACT(scope,'$.selection')) AS BINARY)='all'
                    OR CAST(JSON_UNQUOTE(JSON_EXTRACT(scope,'$.selection')) AS BINARY)='prefix' AND
                        LEFT(OLD.object_key,OCTET_LENGTH(JSON_UNQUOTE(JSON_EXTRACT(scope,'$.prefix'))))=CAST(JSON_UNQUOTE(JSON_EXTRACT(scope,'$.prefix')) AS BINARY)
                    OR CAST(JSON_UNQUOTE(JSON_EXTRACT(scope,'$.selection')) AS BINARY)='objects' AND
                        JSON_CONTAINS(JSON_EXTRACT(scope,'$.keys'),JSON_QUOTE(CAST(OLD.object_key AS CHAR CHARACTER SET utf8mb4))))
                ON DUPLICATE KEY UPDATE object_key=IF(BINARY transfer_changes.object_key=BINARY VALUES(object_key),transfer_changes.object_key,NULL),
                    source_version=NULL,snapshot=NULL,revision=transfer_changes.revision+1;
        END IF;
    END IF;
END;

CREATE TRIGGER `objects_capture_insert` AFTER INSERT ON `objects` FOR EACH ROW BEGIN
    DECLARE readers INTEGER DEFAULT 0;
    IF NEW.stream_id IS NOT NULL THEN
        SELECT subscribers INTO readers FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF readers>0 THEN
            INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
                SELECT t.task_id,CAST(NEW.object_key AS CHAR CHARACTER SET utf8mb4),s.id,
                    JSON_OBJECT('metadata',JSON_EXTRACT(s.metadata,'$'),'checksums',JSON_EXTRACT(s.checksums,'$'),
                        'public',JSON_EXTRACT(IF(s.public_read,'true','false'),'$'),'size',s.size,'etag',s.etag,'payload',s.payload_type)
                FROM transfer_subscriptions t JOIN streams s ON s.id=NEW.stream_id
                WHERE t.bucket_id=NEW.bucket_id AND t.active AND (
                    CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.selection')) AS BINARY)='all'
                    OR CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.selection')) AS BINARY)='prefix' AND
                        LEFT(NEW.object_key,OCTET_LENGTH(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.prefix'))))=CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.prefix')) AS BINARY)
                    OR CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.selection')) AS BINARY)='objects' AND
                        JSON_CONTAINS(JSON_EXTRACT(t.scope,'$.keys'),JSON_QUOTE(CAST(NEW.object_key AS CHAR CHARACTER SET utf8mb4))))
                ON DUPLICATE KEY UPDATE object_key=IF(BINARY transfer_changes.object_key=BINARY VALUES(object_key),transfer_changes.object_key,NULL),
                    source_version=VALUES(source_version),snapshot=VALUES(snapshot),revision=transfer_changes.revision+1;
        END IF;
    END IF;
END;

CREATE TRIGGER `objects_capture_update` AFTER UPDATE ON `objects` FOR EACH ROW BEGIN
    DECLARE readers INTEGER DEFAULT 0;
    IF NOT (OLD.stream_id<=>NEW.stream_id AND OLD.catalog_public<=>NEW.catalog_public) THEN
        SELECT subscribers INTO readers FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF readers>0 THEN
            INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
                SELECT t.task_id,CAST(NEW.object_key AS CHAR CHARACTER SET utf8mb4),s.id,
                    IF(s.id IS NULL,NULL,JSON_OBJECT('metadata',JSON_EXTRACT(s.metadata,'$'),'checksums',JSON_EXTRACT(s.checksums,'$'),
                        'public',JSON_EXTRACT(IF(s.public_read,'true','false'),'$'),'size',s.size,'etag',s.etag,'payload',s.payload_type))
                FROM transfer_subscriptions t LEFT JOIN streams s ON s.id=NEW.stream_id
                WHERE t.bucket_id=NEW.bucket_id AND t.active AND (
                    CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.selection')) AS BINARY)='all'
                    OR CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.selection')) AS BINARY)='prefix' AND
                        LEFT(NEW.object_key,OCTET_LENGTH(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.prefix'))))=CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.prefix')) AS BINARY)
                    OR CAST(JSON_UNQUOTE(JSON_EXTRACT(t.scope,'$.selection')) AS BINARY)='objects' AND
                        JSON_CONTAINS(JSON_EXTRACT(t.scope,'$.keys'),JSON_QUOTE(CAST(NEW.object_key AS CHAR CHARACTER SET utf8mb4))))
                ON DUPLICATE KEY UPDATE object_key=IF(BINARY transfer_changes.object_key=BINARY VALUES(object_key),transfer_changes.object_key,NULL),
                    source_version=VALUES(source_version),snapshot=VALUES(snapshot),revision=transfer_changes.revision+1;
        END IF;
    END IF;
END;

CREATE TRIGGER `objects_notice_delete` AFTER DELETE ON `objects` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (OLD.stream_id IS NOT NULL) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.bucket_id,OLD.object_key)) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'object',OLD.bucket_id,OLD.object_key
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('object'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `objects_notice_insert` AFTER INSERT ON `objects` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (NEW.stream_id IS NOT NULL) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.bucket_id,NEW.object_key)) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'object',NEW.bucket_id,NEW.object_key
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('object'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `objects_notice_update` AFTER UPDATE ON `objects` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (NOT (OLD.stream_id<=>NEW.stream_id)) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.bucket_id,NEW.object_key)) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'object',NEW.bucket_id,NEW.object_key
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('object'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `object_versions_insert` AFTER INSERT ON `objects` FOR EACH ROW BEGIN
    DECLARE mode_value SMALLINT;
    IF NEW.stream_id IS NOT NULL THEN
        SELECT version_mode INTO mode_value FROM buckets WHERE id=NEW.bucket_id LOCK IN SHARE MODE;
        IF mode_value>0 THEN
            UPDATE object_version_clocks SET version_seq=version_seq+1 WHERE bucket_id=NEW.bucket_id;
            IF mode_value=2 THEN
                DELETE FROM object_versions WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND version_id='null';
            END IF;
            INSERT INTO object_versions(bucket_id,object_key,seq,version_id,stream_id,modified_us)
                SELECT bucket_id,NEW.object_key,version_seq,IF(mode_value=1,REPLACE(UUID(),'-',''),'null'),NEW.stream_id,TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6)) FROM object_version_clocks WHERE bucket_id=NEW.bucket_id;
        END IF;
    END IF;
END;

CREATE TRIGGER `object_versions_update` AFTER UPDATE ON `objects` FOR EACH ROW BEGIN
    DECLARE mode_value SMALLINT;
    IF NOT (OLD.stream_id <=> NEW.stream_id) AND OLD.version_switch=NEW.version_switch THEN
        SELECT version_mode INTO mode_value FROM buckets WHERE id=NEW.bucket_id LOCK IN SHARE MODE;
        IF mode_value>0 THEN
            UPDATE object_version_clocks SET version_seq=version_seq+1 WHERE bucket_id=NEW.bucket_id;
            IF mode_value=2 THEN
                DELETE FROM object_versions WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND version_id='null';
            END IF;
            INSERT INTO object_versions(bucket_id,object_key,seq,version_id,stream_id,modified_us)
                SELECT bucket_id,NEW.object_key,version_seq,IF(mode_value=1,REPLACE(UUID(),'-',''),'null'),NEW.stream_id,TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6)) FROM object_version_clocks WHERE bucket_id=NEW.bucket_id;
        END IF;
    END IF;
END;

CREATE TRIGGER `object_version_quota_delete` AFTER DELETE ON `object_versions` FOR EACH ROW BEGIN
    IF OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)>0 THEN
        UPDATE quota_scopes SET used_bytes=used_bytes-(SELECT size FROM streams WHERE id=OLD.stream_id) WHERE ((scope='bucket' AND scope_id=OLD.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=OLD.bucket_id)));
    END IF;
END;

CREATE TRIGGER `object_version_quota_insert` AFTER INSERT ON `object_versions` FOR EACH ROW BEGIN
    IF NEW.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=NEW.bucket_id)>0 THEN
        IF EXISTS(SELECT 1 FROM quota_scopes WHERE ((scope='bucket' AND scope_id=NEW.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=NEW.bucket_id))) AND logical_bytes_limit IS NOT NULL AND used_bytes+reserved_bytes+(SELECT size FROM streams WHERE id=NEW.stream_id)>logical_bytes_limit AND (SELECT size FROM streams WHERE id=NEW.stream_id)>0) THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='version_quota_exceeded'; END IF;
        UPDATE quota_scopes SET used_bytes=used_bytes+(SELECT size FROM streams WHERE id=NEW.stream_id) WHERE ((scope='bucket' AND scope_id=NEW.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=NEW.bucket_id)));
    END IF;
END;

CREATE TRIGGER `packs_notice_update` AFTER UPDATE ON `packs` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND ((NOT (OLD.quarantine_code<=>NEW.quarantine_code) OR NOT (OLD.quarantine_revision<=>NEW.quarantine_revision))) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.storage_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.storage_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `raw_sources_notice_update` AFTER UPDATE ON `raw_sources` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (NOT (OLD.quarantine_code<=>NEW.quarantine_code)) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.storage_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.storage_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `redundancy_required_delete` AFTER DELETE ON `redundancy_links` FOR EACH ROW BEGIN
    IF OLD.synchronous AND OLD.state NOT IN ('pausing','paused','removing') THEN
        UPDATE bucket_change_gates SET required_targets=required_targets-1 WHERE bucket_id=OLD.source_bucket;
    END IF;
END;

CREATE TRIGGER `redundancy_required_insert` AFTER INSERT ON `redundancy_links` FOR EACH ROW BEGIN
    IF NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing') THEN
        UPDATE bucket_change_gates SET required_targets=required_targets+1 WHERE bucket_id=NEW.source_bucket;
    END IF;
END;

CREATE TRIGGER `redundancy_required_update` AFTER UPDATE ON `redundancy_links` FOR EACH ROW BEGIN
    IF (NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing')) <> (OLD.synchronous AND OLD.state NOT IN ('pausing','paused','removing')) THEN
        UPDATE bucket_change_gates SET required_targets=required_targets+IF(NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing'),1,-1) WHERE bucket_id=NEW.source_bucket;
    END IF;
END;

CREATE TRIGGER `storages_notice_delete` AFTER DELETE ON `storages` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',OLD.id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `storages_notice_update` AFTER UPDATE ON `storages` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `storage_profiles_notice_delete` AFTER DELETE ON `storage_profiles` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.storage_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',OLD.storage_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `storage_profiles_notice_update` AFTER UPDATE ON `storage_profiles` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.storage_id,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.storage_id,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `streams_notice_update` AFTER UPDATE ON `streams` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (NEW.stream_type='object' AND NEW.state='ready' AND (NOT (OLD.public_read<=>NEW.public_read) OR NOT (OLD.etag<=>NEW.etag) OR NOT (OLD.size<=>NEW.size) OR NOT (OLD.metadata<=>NEW.metadata) OR NOT (OLD.payload_revision<=>NEW.payload_revision)) AND EXISTS(SELECT 1 FROM objects o WHERE o.bucket_id=NEW.bucket_id AND o.object_key=NEW.object_key AND o.stream_id=NEW.id)) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.bucket_id,NEW.object_key)) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'object',NEW.bucket_id,NEW.object_key
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('object'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `tier_locations_notice_delete` AFTER DELETE ON `tier_locations` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(OLD.home_storage,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',OLD.home_storage,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `tier_locations_notice_insert` AFTER INSERT ON `tier_locations` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.home_storage,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.home_storage,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `tier_locations_notice_update` AFTER UPDATE ON `tier_locations` FOR EACH ROW BEGIN
    DECLARE gate TINYINT;
    IF (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control' AND (NOT (OLD.generation<=>NEW.generation)) THEN
        SELECT id INTO gate FROM notice_membership WHERE id=1 LOCK IN SHARE MODE;
        INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(CRC32(CONCAT(NEW.home_storage,X'')) & 1023),c.generation,UNHEX(REPLACE(UUID(),'-','')),'storage',NEW.home_storage,X''
    FROM notification_consumers c WHERE c.expires_at>UTC_TIMESTAMP(6) AND ('storage'='storage' OR c.role<>'worker')
    ON DUPLICATE KEY UPDATE scope=CASE WHEN node_notices.generation<>VALUES(generation) THEN VALUES(scope)
        WHEN node_notices.scope=VALUES(scope) AND node_notices.resource_id=VALUES(resource_id) AND node_notices.object_key=VALUES(object_key) THEN VALUES(scope)
        WHEN node_notices.scope IN ('object','bucket') AND VALUES(scope) IN ('object','bucket') AND node_notices.resource_id=VALUES(resource_id) THEN 'bucket'
        ELSE 'reset' END,
        generation=VALUES(generation),event_id=VALUES(event_id),resource_id=VALUES(resource_id),object_key=VALUES(object_key),retry_at=NULL;
    END IF;
END;

CREATE TRIGGER `time_capture_insert` AFTER INSERT ON `objects` FOR EACH ROW BEGIN
    DECLARE gate BINARY(16);
    IF NEW.stream_id IS NOT NULL THEN
        SELECT id INTO gate FROM buckets WHERE id=NEW.bucket_id LOCK IN SHARE MODE;
        UPDATE time_restore_items SET target_changed=TRUE WHERE target_key=NEW.object_key AND item_state IN ('add','replace','remove') AND plan_id IN (SELECT id FROM time_restore_plans WHERE target_bucket=NEW.bucket_id AND phase IN ('preview','running'));
        UPDATE bucket_time_windows SET last_us=GREATEST(last_us+1,TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6))),seq=seq+1 WHERE bucket_id=NEW.bucket_id;
        IF ROW_COUNT()>0 THEN INSERT INTO object_time_points(bucket_id,object_key,seq,seen_us,stream_id) SELECT bucket_id,NEW.object_key,seq,last_us,NEW.stream_id FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id; END IF;
    END IF;
END;

CREATE TRIGGER `time_capture_update` AFTER UPDATE ON `objects` FOR EACH ROW BEGIN
    DECLARE gate BINARY(16);
    IF NOT (OLD.stream_id <=> NEW.stream_id) THEN
        SELECT id INTO gate FROM buckets WHERE id=NEW.bucket_id LOCK IN SHARE MODE;
        UPDATE time_restore_items SET target_changed=TRUE WHERE target_key=NEW.object_key AND item_state IN ('add','replace','remove') AND plan_id IN (SELECT id FROM time_restore_plans WHERE target_bucket=NEW.bucket_id AND phase IN ('preview','running'));
        UPDATE bucket_time_windows SET last_us=GREATEST(last_us+1,TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6))),seq=seq+1 WHERE bucket_id=NEW.bucket_id;
        IF ROW_COUNT()>0 THEN INSERT INTO object_time_points(bucket_id,object_key,seq,seen_us,stream_id) SELECT bucket_id,NEW.object_key,seq,last_us,NEW.stream_id FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id; END IF;
    END IF;
END;

CREATE TRIGGER `time_old_head` AFTER UPDATE ON `objects` FOR EACH ROW BEGIN
    IF OLD.stream_id IS NOT NULL AND NOT (OLD.stream_id <=> NEW.stream_id) THEN INSERT IGNORE INTO time_retained_streams(bucket_id,stream_id,bytes) SELECT OLD.bucket_id,OLD.stream_id,s.size FROM streams s WHERE s.id=OLD.stream_id AND OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)=0 AND EXISTS(SELECT 1 FROM object_time_points t WHERE t.bucket_id=OLD.bucket_id AND t.stream_id=OLD.stream_id); END IF;
END;

CREATE TRIGGER `time_old_version` AFTER DELETE ON `object_versions` FOR EACH ROW BEGIN
    IF OLD.stream_id IS NOT NULL THEN INSERT IGNORE INTO time_retained_streams(bucket_id,stream_id,bytes) SELECT OLD.bucket_id,OLD.stream_id,s.size FROM streams s WHERE s.id=OLD.stream_id AND OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)>0 AND EXISTS(SELECT 1 FROM object_time_points t WHERE t.bucket_id=OLD.bucket_id AND t.stream_id=OLD.stream_id) AND NOT EXISTS(SELECT 1 FROM object_versions v WHERE v.bucket_id=OLD.bucket_id AND v.stream_id=OLD.stream_id); END IF;
END;

CREATE TRIGGER `transfer_changes_backlog_delete` AFTER DELETE ON `transfer_changes` FOR EACH ROW BEGIN
    UPDATE redundancy_backlogs SET queued_keys=queued_keys-1 WHERE id=OLD.task_id;
END;

CREATE TRIGGER `transfer_changes_backlog_insert` AFTER INSERT ON `transfer_changes` FOR EACH ROW BEGIN
    UPDATE redundancy_backlogs SET queued_keys=queued_keys+1 WHERE id=NEW.task_id;
END;

CREATE TRIGGER `version_write_receipt` AFTER INSERT ON `object_versions` FOR EACH ROW BEGIN
    IF NEW.seq>0 AND NEW.stream_id IS NOT NULL THEN
        INSERT INTO object_write_receipts(stream_id,version_id) VALUES(NEW.stream_id,NEW.version_id) ON DUPLICATE KEY UPDATE stream_id=NEW.stream_id;
    END IF;
END;
