# 数据库结构

数据库保存对象目录、权限、存储映射、任务和运行状态；载荷位于 storage 或受保护的暂存目录。本文只列出当前公开语义，完整类型、约束、索引和触发器以各后端的快照和迁移（[PostgreSQL](../src/model/backend/postgres)、[MySQL](../src/model/backend/mysql)、[SQLite](../src/model/backend/sqlite)）为准。

数据库初始化使用 `src/model/backend/{postgres,mysql,sqlite}/schema.sql` 的对应结构；已初始化数据库执行所选后端的增量迁移：PostgreSQL 使用 `src/model/backend/postgres/migrations/*.sql`，MySQL 使用 `src/model/backend/mysql/migrations/*.sql`，SQLite 使用 `src/model/backend/sqlite/migrations/*.sql`。已发布迁移不可修改。各数据库的部署模式共用本后端的结构。单主控在元数据库保存节点会话、读取与写入保护、任务领取和投递进度。远端节点通过 control API 访问元数据，各自保管节点身份与持久目录。

下表描述共有数据含义，并列出 PostgreSQL 群集字段；原生类型和约束以各后端迁移为准。MySQL/MariaDB 共用 `src/model/backend/mysql/migrations/`，使用二进制 UUID、自增 BIGINT 内容 ID、UTC `DATETIME(6)` 和二进制对象键。名称比较区分大小写和尾空格；MySQL 使用原生 JSON，MariaDB 使用带 JSON 有效性约束的文本表示。引用、配额和任务更新在同一事务中显式完成；容量 scope 的桶集合使用关联表。SQLite 使用 STRICT 表、16 字节 UUID、整数自增内容 ID、UTC 微秒整数时间、JSON 文本和二进制对象键；写事务使用 `BEGIN IMMEDIATE`，引用与配额同样在事务内显式维护。原生类型不影响对外 ID、分页、时间和字节数的接口语义。

PostgreSQL 的区块、物理编码、区块包、审计事件和巡检问题采用 `UUID` 主键，默认由 `uuidv7()` 生成，所有关联列使用同类型；自然键、复合键、偏移和计数保持原意。MySQL/MariaDB 和 SQLite 的对应主键、外键继续使用整数，仅 `chunks` 增加非空的 16 字节 `uuid`；物理编码和区块包复用既有 `location_id`，streams、raw_sources、fragments、quota_reservations 及其引用也使用原生整数；raw_sources.location_id 和 fragments.location_id 保存非空唯一的文件 UUID。multipart_files 与 Multipart UploadId 保留稳定 UUID，用于暂存文件和协议身份。PostgreSQL 的物理编码和区块包直接以主键作为文件 UUID，无单独 `location_id` 列。API 将身份作为不透明字符串，不要求各数据库部署的 ID 形态相同。

容量分摊在 SQLite 中使用浮点比例并按接口精度输出；配额与实际对象字节账本始终使用整数。数据库空间来自本后端原生统计：SQLite 汇总表和索引页，无法提供的 PG 专属行估算与 vacuum 时间返回 null。

`stream_leases` 只用于群集的跨节点读取与写入保护。单容器通过进程内活动引用协调读写和 GC，不创建或续期 stream lease；请求取消释放引用，重启后按持久状态恢复未完成写入。`storage_permits` 也只供群集协调 storage 并发；单容器使用按 storage 和方向共享的进程内队列。

节点读取通过 `node_reads` 将读取保护绑定到节点、凭据代次、boot 和 fence，并保存操作身份以重放响应；`replica_allowed` 为非空 boolean，默认 false，记录本次匿名公共区块读取是否允许从库分页。`node_read_windows` 保存有界映射，`node_read_sources` 保护窗口实际选择的物理来源，避免对象映射重写后提前回收。`node_read_permits` 关联读取与存储许可；释放读取或保护到期后的清理会级联释放关联记录，续期不能恢复已过期资源。

`node_writes` 以 `(node_id, operation_id)` 为主键，保存凭据代次、boot/fence、32 字节请求摘要、stream/写租约、存储策略与块密钥。stream 和租约具有唯一约束，删除时将回执中的引用置空；操作回执继续保留以支持重试。`expected_size` 可空，`next_batch` 和 `next_offset` 分别从 1、0 起步；`publish_hash` 与 `result` 同时为空或同时保存发布摘要及最多 4 KiB 的结果。状态为 active、aborted 或 published；过期状态由有效租约、对象写令牌和运行权判断。取消通过既有 stream 状态触发器释放配额；活动写入所引用的块密钥计入使用检查，不能提前撤销。

PostgreSQL 的 `node_object_changes` 将节点操作 ID、请求摘要和删除结果随对象变更一起提交。批量删除按请求顺序保存每一项的删除标记版本或错误。节点凭同一操作 ID 重试时会收到原回执，重复出现的对象键仍能分别对应到各自的结果。

`node_write_batches` 以 `(node_id, operation_id, batch_id)` 为主键，级联引用 `node_writes`；保存 32 字节请求摘要、结束偏移、最多 256 KiB 的 JSON 计划、非空 `ready` 标志及可空的 32 字节完成摘要。`packing` 是可空、最多 256 KiB 的 JSON 对象，记录候选写入的包和独立编码目标。上传前保存编码身份和 nonce，完成后将计划缩为 `[]`、清空 `packing` 并保留回执；未完成批次有部分索引。`node_write_permits` 以存储许可 token 为主键，级联关联该批次与 `storage_permits`，按批次索引用于完成、释放和取消。

## 部署、运行设置与身份

| 表 | 关键字段 | 用途 |
| --- | --- | --- |
| `mokyu_meta` | `schema_version`、`deployment_id`、`deployment_mode`、`deployment_mode_revision`、`deployment_key_fingerprint`、`gc_paused`、`maintenance`、`project_management`、`pack_creation_paused` | 部署身份、模式、修订和持久开关 |
| `runtime_settings` | `section`、`value`、`revision`、`updated_at`、`updated_by_user_id` | 类型化的 `web`、`requests`、`uploads`、`metrics`、`maintenance` 分组；Web/CLI 按 revision 更新 |
| `managed_keys` | `id`、`name`、`purpose`、`key_algorithm`、`secret_encrypted`、`fingerprint`、`created_at`、`revoked_at` | Mokyu 生成的 access/signing/block key；密文由 deployment key 保护，fingerprint 全局唯一并在吊销后保留；block 支持 AES-256-GCM、ChaCha20-Poly1305，存储也可关闭加密 |
| `nonce_counters` | `block_key_id`、`type_tag`、`reserved_id` | `(block_key_id,type_tag)` 复合主键；引用托管密钥，类型标记为 0–31，当前 0 为独立区块编码、1 为区块包；非负 `BIGINT` 高水位默认 0，SQLite 为 `INTEGER`，提交后不回退 |
| `nonce_observations` | `block_key_id`、`data`、`revision` | 密钥外键主键；非空 JSON 趋势摘要（SQLite 为合法 JSON 文本）及正整数 CAS 修订，无默认值；每个密钥最多保留 289 个采样点和持久预警，不用于分配或恢复序号 |
| `key_replacements` | `id`、`actor`、`plan`、`result`、`expires_at` | 关联存储换 key 的预览和幂等结果；预览十分钟、完成结果七天，过期由现有清理流程分批回收；不保存密钥材料 |
| `setup_tokens` | `token_hash`、`created_at`、`expires_at` | Web 首次管理员设置的一次性 token；CLI 初始化不依赖它 |
| `web_users`、`sessions`、`api_tokens` | 用户、会话和个人 API token 字段 | Web 认证、CSRF、授权修订和会话撤销 |
| `nodes` | `id`、`name`、`role`、`credential_encrypted`、`credential_generation`、`enabled`、`status`、`recovery_required`、`lease_expires_at`、`node_public_key`、`node_endpoint`、`data_region`、`data_url` | control/worker/data/node/storage 身份和状态；凭据代次为非空正 BIGINT，默认 1，轮换递增 |
| `node_boots` | `node_id`、`credential_generation`、`boot_id`、`created_at`、`retired_at` | `(node_id,boot_id)` 主键，节点级联外键；代次为非空正 BIGINT，两个 ID 为 UUID；创建时间默认数据库时钟，退役时间可空；每代最多 4096 个 boot，轮换后清理旧代历史 |
| `node_sessions` | `node_id`、`credential_generation`、`boot_id`、`fence`、`epoch`、`connection_id`、`expires_at`、`sequence`、`draining` | 每节点一行，主键/级联节点外键及 `(node_id,boot_id)` 外键；ID 为 UUID，代次与 epoch 为正 BIGINT；sequence 非负默认 0，draining 默认 false；其余均非空且无默认值；到期时间为数据库时钟的 90 秒租约 |
| `node_access` | `node_id`、`boot_id`、`sequence`、`request_hash`、`received_at`、`gap_since` | PostgreSQL 每节点一行，UUID 主键/级联节点外键；boot 为 UUID，sequence 为正 BIGINT，摘要为 32 字节 BYTEA，两个时间为 TIMESTAMPTZ；全部非空且无默认值；保存访问观测的去重回执及覆盖缺口，与统计更新原子提交 |
| `notification_consumers` | `node_id`、`generation`、`role`、`expires_at` | PostgreSQL 每节点一个消费代次；UUID 节点主键/级联外键，代次为 UUID，角色为 control/relay/data/worker/node/storage，到期时间为 TIMESTAMPTZ；节点对应连接 ID，control 对应 boot |
| `notifications` | `id`、`transaction_id`、`scope`、`resource_id`、`object_key`、`created_at` | PostgreSQL 事务内的重要缓存事件；UUID 主键，事务 ID 为 xid8；scope 为 object/bucket/storage，资源为 UUID，key 最多 1024 字节；事务、范围、资源和 key 联合唯一，同事务合并相同目标 |
| `notification_targets` | `notification_id`、`node_id`、`generation`、`claim_token`、`claim_until`、`attempts`、`applied_at`、`retired_at` | PostgreSQL 事件、节点、代次复合主键；事件级联外键，UUID 领取令牌与 TIMESTAMPTZ 到期成对出现；应用与退役状态互斥，未完成目标有部分索引；领取过期可由其他 control 重试，完成事件分批回收 |

单容器不创建 `nodes` 记录或 `node.json`。群集节点凭据只写入本节点 `node.json`。释放节点时会清除其凭据、回收任务 lease 并允许同名节点重新注册；部署密钥丢失或改变不能作为普通升级处理。

## 存储群集

群集控制记录与 storage 的物理文件分开。storage 不连接元数据库，使用 `media.json`、`cluster.json` 和不可变清单历史保存介质身份及已确认布局，见[存储群集](storage-clusters.md)。

| 表 | 字段与类型 | 约束 |
| --- | --- | --- |
| `storage_cluster_lock` | `id` 整数 | 主键，仅允许 1；初始化一行，串行化管理目录修改，不用于正文 I/O |
| `storage_clusters` | `id` UUID、`name` 文本、`revision` 正整数、`policy` JSON、`manifest` JSON | 均非空，无字段默认值；UUID 主键，名称唯一且应用限制 1–128 字节；策略和清单通过 CAS 一并保存 |
| `storage_cluster_history` | `cluster_id` UUID、`revision` 正整数、`manifest` JSON、`digest` 64 字符十六进制摘要 | 均非空，无默认值；群集外键，`(cluster_id,revision)` 主键；追加后不可修改 |
| `storage_devices` | `media_id` UUID、`node_id` UUID、可空 `cluster_id` UUID、`observed_at` 整数微秒时间、`announcement` JSON | 介质主键，节点唯一外键，群集外键；除群集外均非空且无默认值；未入群介质也保留登记与旧布局线索 |
| `storage_payloads` | `operation`、`namespace_id`、`payload_id`、`cluster_id` 为 UUID。`revision` 为正整数，`intent` 为 JSON，`state` 默认为 prepared。`write_until`、`protected_until`、`collect_after` 为微秒整数，默认 0。`collect_after` 为下次回收时间，`collect_cursor` 为上次扫描到的分片 UUID | 回收游标和回收租约标识 `collect_token` 可空。持有租约期间，`collect_after` 记录租约到期时间。操作为主键，命名空间、载荷和修订联合唯一，群集为外键。状态可取 prepared、published 或 retired。保护水位与重试时间非负。按命名空间、状态、回收重试时间和操作建立索引 |
| `storage_fragments` | `id`、`operation`、`media_id` 为 UUID；`sequence`、`copy_index`、`shard_index`、`file_bytes` 为整数；`header` 二进制；`required` 布尔；`root`、`commitment` 可空二进制；`deleted` 布尔默认 false | 除两种摘要外全部非空；分片主键、操作外键和操作/序号/套号/片号唯一；头恰为 320 字节；两个摘要同时为空或各 32 字节；文件至少 432 字节；按介质/操作及操作/删除状态/分片建立索引 |
| `storage_repairs` | `id`、`operation` 为 UUID；`sequence` 为整数；`original_receipt` JSON；`candidate_id` 可空 UUID，`candidate` 可空 JSON；`state` 文本默认 queued；`original_removed`、`candidate_removed`、`collecting` 布尔默认 false；`protected_until` 非负微秒整数默认 0 | 原片 UUID 主键、载荷操作外键；其余字段非空且无默认值；状态限 queued/healthy/writing/installed；按操作/状态/原片索引。保留原回执和新片候选，切换只更新原物理槽位 |
| `storage_backups` | `id`、`operation` 为 UUID；`ordinal` 为 0–255；`storage_group` 可空；`created_at`、`verify_since`、可空 `verified_at` 为微秒整数 | 备份任务主键，载荷外键；操作内序号唯一、已分配的组唯一。核验起点默认 0，其余字段无默认值。按完成时间和建立时间查询欠账 |
| `storage_backup_files` | `backup_id`、`media_id` 为 UUID，`sequence`、`shard` 为整数，`receipt` JSON，`verified_at` 可空微秒整数 | 备份任务/序号/分片联合主键、任务外键，其他字段均非空且无默认值。独立保存备份实际介质和原始分片回执，支持按介质查找与按时间复核 |
| `storage_backup_discards` | `media_id`、`fragment_id` 为 UUID 联合主键，`receipt` 保存原分片回执，`ready_at` 为微秒整数，`token` 为可空 UUID，`removed` 默认为假 | 撤回未确认的分片时登记。按到期时间领取清理，删除许可过期前保留记录，以隔离迟到的请求。SQLite 按删除状态和到期时间分页扫描，并按备份、序列和分片查找已移交的文件 |
| `storage_member_moves` | 群集、盘组、源介质、目标介质、状态、限速与检查时间 | 一次迁移独占两个端点；按群集和状态查找可续跑任务，切换后旧片仍受读取租约与恢复点保护 |
| `storage_backup_moves` | 迁移任务、备份、序号、分片、原回执和复制/清除标记 | 任务/备份/序号/分片联合主键；逐片核对后才切换同一备份组的介质，保留回滚和清理进度 |
| `storage_cluster_runs` | 群集、布局修订、操作、扫描上界与游标、操作租约、限速及已核验字节；成员和灾后读取的备份组可空 | 保存重建、巡检和同步进度；只有指定备份组的在任重建任务可以读取已核验的备份片 |
| `storage_run_snapshots` | 任务、后端和快照 UUID | 任务/后端联合主键；重建逐后端等待新的恢复点确认，中断后可继续 |
| `storage_backup_scans` | `cluster_id`、`after_id`、`through_id` 为 UUID，`verify_since`、`last_served` 为微秒整数 | 群集主键与级联删除外键。每次请求记录扫描上界，按最近服务时间轮转。重启后从最后一页继续 |
| `storage_recovery_objects` | `catalog` UUID，`path_hash` 二进制，`path` 文本，`revision` 整数，`published` 布尔，`intent` JSON | 全部非空且无默认值；恢复目录/路径摘要联合主键，目录外键级联删除。保留完整路径以核对摘要碰撞；不发布为在线映射 |
| `storage_recovery_shards` | `catalog`、`operation` 为 UUID，`sequence`、`copy_index`、`shard_index` 为整数，`receipt` JSON | 全部非空且无默认值；目录/操作/序号/分片/套号联合主键，目录外键级联删除。还原指定来源的候选回执 |
| `storage_recovery_catalogs` | `id`、`namespace_id` 为 UUID，`anchor` 为历史群集清单 JSON，`publication` 为可空发布证明 JSON，`indexed_revision` 为非负整数默认 0 | 除发布证明外非空；恢复目录 UUID 主键，固定命名空间、受信布局和恢复水位；按连续证明建立文件目录，未完成时禁止读取目录 |
| `storage_recovery_files` | `catalog`、`operation` 为 UUID；`path_hash` 为 32 字节摘要，`path` 文本；`publication_revision`、`through_sequence` 为整数；`part` JSON，`decoded` 可空 JSON；`retired` 布尔默认 false | 目录/操作联合主键、目录外键级联删除；修订为正数，水位非负；按目录/路径摘要/修订建立索引，退役版本不会回退为旧文件；解析摘要绑定日志密钥及已验证载荷摘要 |
| `storage_journal_sources` | `operation`、`namespace_id`、`cursor_id` 为 UUID；`path` 文本；`revision` 正整数默认 1，`allocated_revision`、`published_revision` 非负整数默认 0；`file_id` 可空 UUID | 操作主键及载荷外键；只登记元数据日志依赖的物理来源，按修订和分页游标条件分配；文件删除时清空文件外键，来源保护另行结算；已发布物理修订仅在恢复证据确认后推进，不随旧日志文件清理丢失 |
| `storage_journal_publications` | `id`、`namespace_id`、`cluster_id` 为 UUID；`revision`、`manifest_revision` 为正整数；`proof` JSON；`settled` 布尔默认 false | 全部非空；证据主键、命名空间/修订唯一；保存签名发布链、引导标记及完整载荷清单，结算与日志水位同事务 |
| `storage_journal_receipts` | `namespace_id`、`media_id` 为 UUID；`revision` 非负整数 | 全部非空，无字段默认值；命名空间/介质联合主键；记录逐介质已确认的连续发布证据，用于中断重试和新成员补齐 |
| `journal_snapshots` 的原生检查点 | `checkpoint_body` 可空二进制；`checkpoint_size` 非空整数默认 0 | 原生后端保存独立路径认证的检查点正文，发布成功后释放正文，保留实际字节数供回收统计；local/S3 沿用索引正文 |
| `storage_recovery_cursors` | `catalog`、`media` 为 UUID，`scope` 文本，`revision` 正整数，`cursor_value` JSON，`batch_hash` 32 字节二进制 | 全部非空，无默认值；目录/介质/扫描范围联合主键，目录外键级联删除；游标与同批记录在一个事务提交 |
| `storage_recovery_entries` | `catalog`、`owner_id`、`id` 为 UUID；`category`、`position`、`encoded_bytes` 为整数；`content_hash` 为 32 字节摘要，`content` 为 JSON | 全部非空，无默认值；目录/类别/记录/位置联合主键；类别 0–6，位置非负，单项至多 8 MiB；目录外键级联删除，按目录/类别/所属载荷/记录/位置建立索引；物理记录的暂存身份包含日志写入代次 |

UUID、JSON 和整数分别使用各数据库的原生表示，SQLite 为受约束的 BLOB、TEXT 和 INTEGER。`storages.cluster_id` 为可空群集外键，原生 `mokyu` 后端必须绑定群集且不得带 local/S3 连接字段，其他类型必须为空。群集成员尚未完成排空时不能释放节点身份；本机数据不会随节点凭据轮换删除。

物理映射按载荷操作锁定，批次最多 256 个目标；不会把管理目录锁用于正文流式 I/O。写入计划先持久保存，回执只证明分片完整，载荷发布另有事务边界。读写保护到期前不能物理回收，退役操作仍保留身份以拒绝迟到重放。文件字段见[原生分片格式](storage-fragments.md)。

## storage、桶与对象

| 表 | 关键字段 | 约束 |
| --- | --- | --- |
| `storages` | `id`、`name`、`type`、`path`、`endpoint_url`、`remote_bucket_name`、`region`、`prefix`、加密凭据、`identity_marker`、`block_key_id`、`enabled` | `type` 为 `local`、`s3` 或 `mokyu`；后者绑定群集，前两者保存连接信息时核对已有 `mokyu.json`，不会把空目标隐式初始化 |
| `storage_profiles` | `storage_id`、`revision`、`cdc_enabled`、`deduplication_enabled`、`write_processing`、`write_durability`（非空，默认 durable，可选 buffered/volatile）、`write_flush_interval`（bigint/SQLite integer，秒，默认 0）、`write_backlog_max_age`（相同类型，秒，默认 300）、`background_scheduling`（非空文本，默认 balanced，可选 foreground）、`public_cache_validation`（非空文本，默认 strict，可选 background）、`cors_cache_enabled`（非空布尔，SQLite integer 0/1，默认 false）、`public_cache_refresh_interval` / `public_cache_max_age`（非空时长文本，默认 1s / 5s）、`read_source_validation`（strict/background，默认 strict）、`source_validation_max_age`（时长文本，默认 5s）、`read_integrity`（inline/background/off，默认 inline）、`http_compression_enabled`（布尔，默认 true）、`file_delivery`（非空文本，默认 application，或 x_accel_redirect/x_sendfile）、`file_delivery_prefix`（可空文本，代理模式必填，application 为 null）、`upload_cache_overflow`（fallback/reject）、`relay_region`（可空的 Mokyu 中转地区）、连接/重试、cache、compression、pack、integrity、migration、并发和字节预算字段 | 每个 storage 一行类型化策略；storage 级读写/control/维护及完整性预算在群集内共享 |
| `storage_permits` | `token`、`storage_id`、`direction`、`holder_id`、`acquired_at`、`expires_at` | 短租约，按 storage 和方向限制群集总并发 |
| `buckets` | `id`、`name`、`project_id`、`storage_id`、设置和状态字段 | `storage_id` 创建时绑定且不可修改；同一 storage 内去重，跨 storage 不去重 |
| `bucket_domains` | `host`、`bucket_id` | 自定义域名到桶的唯一映射，按小写主机名保存 |
| `objects`、`streams`、`extents`、`fragments` | `object_key`、`stream_type`、`payload_type`、`payload_revision`、`write_token`、`catalog_category`、范围映射、片段状态 | 对象目录和版本发布；完整 ready stream 才能发布；catalog_category 是文件分类，catalog_type 是 MIME type |

storage 连接和 profile 修改只改变后续写入及新请求的策略；已登记的后台去重继续按接收时的义务完成。存量载荷的加密、压缩或区块包转换必须显式启动 `storage rewrite` 或 `storage unpack` 任务。

`streams.http_compression` 是内部响应压缩摘要：PostgreSQL 使用 JSONB，MySQL/MariaDB 使用 JSON，SQLite 使用带 json_valid 检查的 TEXT，默认 `{}`，不通过对象 API 暴露。`estimated_size` 在最终发布时按 extent 引用累计，重复引用重复计数；完整独立区块采用已知存储长度，其余采用原始长度。`version` 是压缩策略修订；`zstd`、`br`、`gzip` 缺失表示未知，0 表示完整尝试收益不足，正数是实际编码长度。

各算法观测通过后端原子更新合并，同策略保留未知键，切换策略只保留有效预估并清除全部旧算法结果；旧节点不能覆盖新策略。观测只写 ready stream，遵守维护、运行模式与所有者边界，不改变对象时间、ETag 或目录 revision。内存队列有界且允许丢弃，数据库中没有额外观测任务或租约；读取不等待回写。

### 外部存储桶

| 表 | 关键字段 | 约束 |
| --- | --- | --- |
| `external_buckets` | `id`、`project_id`、`name`、`connection`、`revision`、加密凭据、`enabled` | 项目内名称唯一；连接修订控制并发更新；不属于内部 storages |
| `member_external_grants`、`token_external_grants` | 成员或 Token 身份、`bucket_id`、`actions` | 与内部桶授权分开，只允许列举、读取、写入、删除；成员资源属于同一项目 |
| `external_tests` | `id`、`external_id`、`revision`、`connection_encrypted`、`node_id`、`attempts`、`report`、`cleanup_required` | id 对应任务；报告包含阶段与产物身份；删除连接后 external_id 置空，报告保留；未解决清理的测试不随常规任务 GC 回收 |

外部测试使用任务执行令牌和固定的加密连接快照。群集的 `node_work` 分配在完成阶段时同时清除计划及临时凭据，保留请求/结果摘要；测试完成或停止恢复时清除该测试的全部历史执行材料。

## 原始来源与范围

`streams.payload_type` 为 `chunks`（默认）或 `raw`，`payload_revision` 为正整数、默认 1。旧对象继续采用原表示；原始对象不创建 `extents` 或 `chunks` 行。

| 表 | 字段与约束 | 索引与生命周期 |
| --- | --- | --- |
| `raw_sources` | 原生 `id` 主键；MySQL/MariaDB/SQLite 另有非空唯一的文件 UUID `location_id`，PostgreSQL 复用主键；`storage_id` 非空外键，`owner_stream` 可空外键、删除 stream 时置空；`medium` 默认 local、`durability` 默认 durable、`boot_id` 可空；`state` 默认 writing；`size` 非负、默认 0；`digest` 可空 16 字节、ready 时必须存在；`content_hash` 可空 32 字节、`upload_id` 可空，`pending_upload` 默认 false；可空 `processing_task` 外键指向后台 CDC 的 upload 任务；正整数 `revision` 默认 1、`profile_revision` 非空；可空隔离时间/代码；创建和未引用时间默认当前时间 | 按 storage/state/unreferenced_at/id 查回收候选，按 owner 查未完成写入，以 raw_sources_sync 索引查询健康 ready 的 buffered/volatile 来源；非空内容摘要按 storage/content_hash/size 唯一；被 raw_ranges 引用时不可删除 |
| `raw_ranges` | `stream_id` 外键、删除 stream 时级联；`offset_bytes` 与 `length` 非负；`source_id` 非空来源外键；`source_offset` 非负、默认 0 | 主键 `(stream_id,offset_bytes)`，来源反查索引；发布事务检查有序连续、边界与来源健康，GC 分批释放引用 |
| `raw_processing` | `stream_id` 主键及级联外键，`source_id` 非空级联外键；`payload_revision` 非空；可空 32 字节 `content_hash`、`source_revision`、执行 `token` 和 `lease_expires_at`；`next_attempt_at` 默认当前时间、`attempts` 默认 0、`last_error` 可空 | 按 `(next_attempt_at,stream_id)` 扫描已发布 raw 对象；单容器直接执行，群集领取/续租及最终提交验证节点身份；读保护排空后原子切换来源，删除对象取消无用工作 |

| `raw_uploads` | `source_id` 主键及级联外键；可空执行 `token`、32 字节 `content_hash`、`last_error`；`deduplicate`、`background` 固定接收时策略；`next_attempt_at` 默认当前时间、`attempts` 默认 0 | S3 raw 的必须排空队列，群集另保存 `node_id` 和 `lease_expires_at`，只由所属节点处理；按来源保存，不依赖原对象名称；失败保留唯一缓存，完成后清除待上传标记并释放 pin |

UUID、时间、整数分别使用各数据库既有原生类型。原始来源使用 local、memory 或 shared，确认策略为 durable、buffered 或 volatile；memory 必须带非空 boot_id，其余介质必须为空；完整读取校验长度和 MD5。逻辑用量按对象字节计量，物理用量按独立来源去重，并将共享收益归属到相应桶和项目；raw 没有编码节省。物理库存同时区分保留引用及待回收来源。

## 逻辑区块和物理来源

| 表 | 关键字段 | 说明 |
| --- | --- | --- |
| `chunks` | `id`、持久 UUID、`storage_id`、`hash`、`raw_size`、`standalone_size`、`encryption_algorithm`、`block_key_id`、`standalone_compressed`、`current_encoding_id`、`pack_id`、状态和回收时间 | 按 `storage_id + hash + raw_size` 去重；逻辑区块身份不因重写改变 |
| `chunk_encodings` | `encoding_id`、`chunk_id`、物理 UUID、`storage_id`、`standalone_size`、`standalone_compressed`、`encryption_algorithm`、`block_key_id`、`nonce_id`、`nonce`、`encoding_fingerprint`、`sync_pending`（非空、默认 false）、`boot_id`（可空，非空时必须 sync_pending）、状态和发布时间 | 独立区块的实际物理来源；同一逻辑区块最多一个 ready 独立来源；encodings_sync 索引枚举尚需文件同步的健康 ready/uploading 来源 |
| `packs`、`pack_members` | pack 的主键与物理 UUID、`storage_id`、`nonce_id`、加密/压缩字段、`pack_fingerprint` 及成员偏移 | 区块包来源和成员映射；只收纳同一 storage 的完整区块 |
| `pack_inputs`、`pack_maintenance`、`pack_changes` | 任务输入保护、游标、generation 和下一次检查时间 | 使打包、复用、回收和 Range 优化可恢复 |

`encoding_fingerprint` 和 `pack_fingerprint` 由 key、算法、压缩及对应 profile 计算。保存 profile 不自动重写存量；rewrite 根据 fingerprint 跳过已符合策略的来源。

物理来源的 `nonce_id` 是可空正整数 `BIGINT`（SQLite 为 `INTEGER`），默认空。未加密来源同时清空 key、nonce 和 `nonce_id`；加密来源在进入 ready 前必须具备三者。计数预留与业务主键独立，生命周期回收不删除或降低 `nonce_counters` 的高水位，见[存储格式](storage-format.md)。

## 上传、暂存和配额

物理回收使用独立的 `gc_retry_at`。区块编码、区块包、raw 来源或桶后端的暂存文件删除失败后会记录下次尝试时间。重试沿用原来的引用保护与最短存储期限。数据节点每次填满一批后，把下一次优先检查的文件类型记入 `storages.gc_next_kind`。

对 S3 后端，已通过回收检查的区块编码和区块包可按批删除，每个请求最多 128 个键。Mokyu 按键核对后端回执，成功的键完成回收，缺少确认或返回错误的键稍后重试。后端拒绝批量删除时，Mokyu 可改为逐键删除。

| 表 | 关键字段 | 用途 |
| --- | --- | --- |
| `uploads`、`parts`、`web_uploads` | 上传状态、`write_token`、清单、`completion_token`、`completion_expires_at`、校验和 | S3 multipart 和 Web 上传；完成租约保护同一清单的执行和发布 |
| `multipart_files` | 文件 UUID、`upload_id`、`storage_id`、可空原生 `source_id`、open/sealed/deleting 状态、`reclaim_pending` | raw 分片的追加文件和单容器组装检查点；群集增加 `node_id`，按所属节点回收；fragments 记录文件 UUID 与偏移。检查点位于本地后端或 S3 的节点写缓存，分片仍引用时不可回收 |
| `pending_uploads` | `chunk_id`、`stream_id`、`staged_size`、`source_pack_id`、`node_id`、可空 `encoding_policy` JSON、重试和 lease 字段 | 节点本地待上传区块；新块保存接受时的压缩、组包和密钥设置，仅相同设置合并批次；最终确认后释放写占用并保留读缓存 |
| `staging_objects` | `storage_id`、`object_key`、`bytes`、`created_at` | 按桶后端计量已转存 CDC Multipart 尾块的字节账本 |
| `quota_scopes` | `scope`、`scope_id`、用量、`logical_bytes_limit`、`inflight_bytes_limit`、`bucket_count_limit`、`cached_bytes` | project/bucket 配额；NULL 表示不限，0 表示禁止新增 |
| `quota_reservations`、`quota_writes` | reservation、预留、inflight 和替换对象字段 | 接收、覆盖、发布、取消和恢复过程中的事务记账 |

群集 raw 原生 Multipart 复用 `uploads.raw_source_id` 保护最终候选，`remote_token`、`remote_expires_at` 管理初始化与清理，`remote_manifest_hash` 固定最终清单。`parts` 保存 `remote_node_id`、`remote_etag`、执行 token/租约、重试时间/错误和写缓存计费标志，确认必须匹配确切分片代次和所属节点。原生传输复用 `stream_leases` 保护读取；没有清理完最终候选引用的上传不删除历史记录。

配额按原始逻辑字节计量，与去重和压缩无关。数据库函数在同一事务中锁定 project 和 bucket 账本，保证并发上传不会超额。

## 图片样式

`buckets.image_policy` 和 `image_revision` 保存桶的图片策略及目录修订；`image_styles` 按桶和名称保存样式、启用状态和规则。导入令牌 `image_import_token` 用于协调分批导入。保存时核对修订、路径保留和映射系列，过期编辑不能覆盖同时发生的更改。派生图片不存入数据库，其丢失不影响原始对象。

## 镜像回源

| 表与字段 | 类型、默认值与约束 |
| --- | --- |
| `bucket_mirroring.bucket_id` | 桶 UUID 主键，外键随桶删除 |
| `revision`、`enabled` | BIGINT 正修订；boolean 默认 false |
| `config_encrypted` | 非空二进制配置，密文认证绑定桶 UUID 与修订 |
| `authority` | 可空 JSONB / JSON / TEXT，保存规则维护者及授权修订、公开读取和私网访问要求、外部来源身份；缺少授权记录的规则拒绝启动填充 |
| `mirroring_keys.bucket_id`、`object_key` | 联合主键；对象键沿用各数据库的不透明键表示，桶外键级联删除 |
| `blocked` | 非空 boolean，默认 false；删除屏蔽不按时间自动过期 |
| `task_id` | 可空 UUID、唯一索引；任务外键删除时置空 |
| `revision` | 非空 BIGINT，默认 0，任务接受的规则修订 |
| `external_id`、`external_revision` | 可空 UUID / BIGINT，固定当前源连接身份与修订 |
| `missing_until`、`retry_after` | 非空 BIGINT，默认 0，分别为源站 404 缓存和失败退避的 Unix 秒期限 |

UUID 在 PostgreSQL 为 UUID、MySQL 为 BINARY(16)、SQLite 为 BLOB；配置密文分别为 BYTEA、MEDIUMBLOB、BLOB。回源任务复用 `tasks` 的执行令牌、状态和进度。普通上传、删除、规则变更和最终发布在既有事务边界核验目标所有权，回源中间状态不进入对象元数据日志。

## 智能分层

`bucket_tiering` 记录桶的热端、冷端及其命名空间、策略修订和开始观察的时间。`physical_demand` 按物理 UUID 记录最近读取、请求数、实际返回的源字节数和回源次数；`physical_demand_windows` 保存小时聚合。包成员单独统计需求，但不单独迁移。节点通过既有观测批次幂等提交，覆盖断档会重新开始降冷观察期。

`tier_locations` 以物理单位类型与不可变 UUID 为键，保存当前后端、实际地址、编码材料和位置代次。对象、去重身份和逻辑配额不随位置改变。`tier_moves` 对同一物理单位只保留一个在途任务；记录候选地址、来源代次、分片检查点和校验回执。校验且重新检查策略后才切换位置；旧文件在读取保护期、后端最短保留期和在途引用均解除后才回收。`tier_scans` 保存每桶的观察游标及修订，关闭再启用也不会复用先前修订。

## 存储冗余

`redundancy_catalog` 串行化关系的创建和解除；`redundancy_links` 保存来源、目标、目标物理命名空间、配置修订和对账游标。内部目标前缀的写入保护和对象发布在同一事务中检查。来源变化写入 `transfer_changes`，同一关系与对象键合并；`redundancy_backlogs` 随实际插入和删除计数并约束容量。一次性复制任务不消耗冗余预算。

`replica_publications` 保存一次写入的来源引用和确认结果，`replica_targets` 固定该次写入需要的目标、旧版本、候选与传输任务。严格写入在一个发布事务中安装源和全部目标；弱确认写入保留未完成目标的来源引用。

关联的 `transfer_runs`、`transfer_items` 和物理来源引用记录用于恢复。收到通知仅唤醒消费者；已验证的当前来源版本及目标回执才计入确认数。暂停、恢复和解除经过任务状态机处理，保留已发布目标；未完成发布使用任务代次和所有者校验。

## 复制检查点

| 表 | 作用 |
| --- | --- |
| `transfer_runs` | 关联已有 `storage_migration` 任务，保存 `operation=replication` 的范围、权限来源、存储配置修订、扫描游标、验证代次及阶段/进度 |
| `transfer_items` | 每个源/目标 key 的预期版本、来源保护、写入候选、映射进度和最终结果；来源与候选使用 stream 外键，活动保护同时参与 GC 选择和领取判断 |
| `bucket_change_gates`、`transfer_subscriptions` | 桶发布的共享提交边界及活动复制范围；激活和封口使用独占边界，不在事务外缓存订阅是否存在 |
| `journal_buckets` | 元数据日志捕获代次、业务提交序、已发布序和初始扫描游标。保留关闭桶的恢复边界 |
| `journal_stores`、`journal_files` | 每个后端的写入策略、发布租约、编码序与确认序。段有独立身份、前驱摘要、大小、S3 对象回执和开放时间 |
| `journal_file_frames`、`journal_parts`、`journal_file_entries` | 发布前的不可变认证帧、上传 ID 对应的 part 回执，以及各桶变更所占的帧位置。收到整段回执后释放待上传帧 |
| `journal_drafts`、`journal_dictionary`、`journal_holds` | 分页加密准备的对象映射、同一日志代次内已登记的密钥与物理描述，以及实际来源的保留引用 |
| `journal_entries` | 对象发布事务内的待导出记录，保存桶内顺序、对象键、读取属性和载荷版本引用。来源流参与 GC 保护 |
| `transfer_changes` | 按任务和对象 key 合并的持久变更，保存版本、元数据、权限与消费修订；来源外键参与 GC 保护，封口后保留至确认、冲突或取消 |
| `transfer_sources` | 按任务、来源类型及原生来源 ID 去重的 raw/chunk/pack 依赖；raw 保存完整验证对应的来源快照和代次，活动任务保护其物理来源 |
| `transfer_connections` | 活动外部任务使用的连接修订与加密凭据，密文绑定任务和资源；阻止删除引用中的外部资源，结束后释放 |
| `transfer_external_items`、`transfer_external_parts` | 每对象的来源/目标观察、Multipart ID、正文与权限阶段及分段大小、ETag、SHA-256；后端 I/O 在数据库事务之外执行，回执按当前任务令牌、代次和已保存状态提交 |
| `transfer_imports` | 外部导入当前分段的候选 stream 与节点写入身份；封存分段复用普通物理映射，追加到任务根候选后释放；启动恢复、GC 和任务清理共同保护未发布数据 |

内部对象发布、Move 源删除和项目完成记录在同一事务提交。扫描上界、封口状态和目标确认回执与任务进度一起保存；目标回执限制增量覆盖和可选删除的范围。暂停保留来源，完成、跳过、冲突和取消释放相应保护；已结束任务的来源依赖记录仅作为历史。外部写入通过条件请求和持久回执对账，不属于数据库事务。单容器仍使用本地任务执行令牌，群集的正文验证由 worker/node 执行。

## 任务、审计与统计

| 表 | 关键字段 | 用途 |
| --- | --- | --- |
| `tasks` | `task_type`、`detail.policy`、`cursor`、`parent_task_id`、`execution_scope`、`target_node_id`、`batch_total`、`batch_completed`、状态和执行令牌/lease 字段 | pack 任务在 detail.policy 中区分维护策略；single 在同一任务中按存储推进，群集拆分存储子任务；不依赖本机目录的群集任务由所有 worker 平等领取 |
| `maintenance_controls`、`maintenance_previews` | `policy`、策略暂停状态、预览参数、确认指纹和 task 回执 | GC、pack、rewrite、迁移、清查和破坏性操作的安全控制 |
| `integrity_issues`、`integrity_packs` | 巡检对象、位置、错误和共享 pack 记录 | 完整性任务只报告问题，不自动修复 |
| `storage_rate_state` | `storage_id`、`metric`、`tokens`、`replenished_at` | 群集巡检的共享 RPS 与字节预算；单容器使用内存状态 |
| `audit_events`、`media_operations` | actor、来源、请求、结果和幂等回执 | 管理操作审计与媒体操作幂等 |
| `usage_summary`、`usage_history`、`runtime_samples` | 范围摘要、历史采样和进程指标 | Web/CLI 统计展示，不参与权限或配额准入 |

single 任务不设置节点或过期 lease，重启后按持久状态恢复。群集任务在节点关闭或 lease 过期时回到可恢复状态。模式切换要求非终态任务已排空；保留的失败任务在 `detail.execution_mode` 记录原模式，不能在另一模式恢复。涉及某个 Data 本机目录的任务固定 `target_node_id`；共享 S3、数据库和 storage profile 的任务可由任意 worker 承担。

任务发布、游标更新和收尾校验本次领取的 lease token。重新领取后，旧执行不能提交结果或清理新执行的输入与临时来源。失败处理和临时来源回收在同一事务内完成；准备中的 pack、encoding 按 `owner_task` 建立部分索引。

single 的 pack/repack/reuse/reclaim/Range/unpack 将存储列表、profile revision、当前存储和快照上界保存在任务 detail 中。存储切换与游标清空在同一事务提交，processed 累计实际处理数量。暂停、失败和重启沿用原任务；profile 版本改变时暂停，显式恢复采用当前存储的新版本。

single 的 integrity 同样只创建一个任务，按各存储的对象和 chunk 上界执行 metadata/head/full 检查。问题、累计检查数、阶段和游标在同一事务保存，跨存储与重启后继续累计；任务的 issues 接口与 JSONL 报告覆盖整次巡检。群集保留按存储分派的子任务。

single 的 GC 和 cleanup 在一个任务中逐存储处理有界批次，cleanup 先执行 history 阶段。detail.report 保留 history 报告和按存储累计的清理计数，processed 保留总进度；存储切换与报告保存由同一执行代次保护。群集继续使用独立 history 和 storage 子任务。

single 的用量采样不创建 usage 任务：在一次刷新超时预算内依次读取部署与各存储统计，成功后一起更新本机快照，失败保留旧值并标记刷新错误。查询新权限范围仍唤醒采样，历史统计继续持久化；usage 子任务仅用于群集。

## 迁移和历史

迁移文件位于 `src/model/backend/{postgres,mysql,sqlite}/migrations/`，版本采用 UTC+8 的 `YYYYMMDDHHMMSS`，按 64 位整数存储。空库新安装执行对应数据库的 `schema.sql` 快照；已初始化数据库按 `mokyu_meta.schema_version` 执行增量迁移。非空未知结构拒绝启动，已发布迁移不可改写。兼容条件和操作步骤见[部署与恢复](deployment-and-recovery.md#升级与数据库迁移)。当前结构以迁移执行后的结果为准，历史文件中的旧名称不代表当前字段。

PostgreSQL 群集的 `node_reports` 按 node_id 保存一份最新报告，boot_id 与 sequence 防止旧进程和乱序覆盖。metadata 保存脱敏加载配置与修订，status 保存有限的运行快照；两者分别限制为 64 KiB 和 32 KiB。只由有效注册身份更新，不使用公共读取从库。普通单容器不写远端节点报告。MySQL、MariaDB 和 SQLite 的单主控将最新报告保存在节点记录中，采样历史另存。正在执行的节点任务通过 tasks_node_running 部分索引查询。

群集历史保存在 `node_runtime_samples`，按 node_id、boot_id、sequence 去重，记录数据库接收时间、进程单调运行时间及最多 16 KiB 的指标。各节点独立采样；control 仅协调汇总与清理。带 `scope=cluster` 的汇总进入 `runtime_samples`，保留当时的预期、报告和有效差分节点数；旧无归属记录不混入群集曲线。按节点/时间与群集 scope 建立索引，过期历史按每批 1000 项清理。

### 来源隔离字段

`chunk_encodings` 和 `packs` 的 `quarantined_at`、`quarantine_code` 与 `quarantine_revision` 独立于原生命周期状态。隔离时间和代码同时为空或同时有值；隔离/完整复检成功均递增代次。物理来源退休后保留隔离证据，逻辑 chunk 和 extents 不变。

引用与最终发布按固定顺序锁逻辑区块、独立编码、pack，当前写库重新判断合格来源。pack/rewrite/cache 批次在任务内部保存有界的来源 ID/隔离代次快照，发布时逐输入比较；仅重查当前“未隔离”不足以防止中间隔离又解除的竞争。群集完整复检通过有效执行任务保护目标物理位置，单容器使用既有本机 pin。

PostgreSQL 的逻辑区块资格检查使用 `FOR KEY SHARE`，新增引用及 extent 维护触发器使用 `FOR NO KEY UPDATE`，避免最终发布与普通引用互相串行等待。GC、pack/rewrite、缓存来源切换与恢复等改变区块状态或来源映射的入口仍先取 `FOR UPDATE`；物理来源资格检查使用 `FOR SHARE` 阻止同时隔离。引用已经有效时不重复写入相同的 `unreferenced_at=NULL`。

群集区块上传和重传恢复在 `chunk_encodings.owner_stream` 登记 writing stream；它与 `owner_task` 互斥，外键禁止在释放候选前删除流。PostgreSQL/SQLite 用 CHECK，MySQL/MariaDB 用写入触发器保证互斥。`recovery_pending` 标记尚未确认外部写入结果的物理来源，不赋予读取或引用资格。群集领取使用 `chunks.owner_stream`、有效写租约和任务 token；准备上传、缓存 staging、建立引用和完成均在短事务中重验写者。领取过期后使用新的 chunk/encoding 身份，迟到写入不能发布到新领取；未知结果沿原物理身份保留回收记录。单容器使用本机同内容锁，不创建群集写租约。

候选登记与最终切换是两个短事务，中间的编码、写入和完整回读不持有新增来源行锁。最终事务比较来源快照并重新验证授权、写代次、模式、节点和存储策略，退休旧独立来源，发布新编码并建立当前写入的引用；pack 成员只解除逻辑 chunk 的当前 pack 绑定，不删除物理成员布局。并发胜者已提供合格来源时，退役本次候选并复用胜者。

流回收先退休并解绑其候选。`recovery_pending=true` 的候选即使已标记 deleted，也继续参与重复物理回收，并阻止 encoding/chunk 历史记录被提前清理；至少经过删除保留窗口后再次成功删除才清除此标记。已验证发布或确认未使用的完整候选沿用正常物理回收规则。

## 单主控运行状态

单主控模式在元数据库保存模式修订、持有者代次、共享任务归属、远端运行记录及操作回执。已签发的读取来源、配额和写入候选保持事务保护。节点身份、运行报告、每节点与汇总采样分开保存。已释放节点的历史观察记录按保留期限清理。
