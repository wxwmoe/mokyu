# 部署、升级与恢复

默认部署运行一个单容器模式实例，同时提供管理、S3 和公共读，独占一个数据库、data 目录和存储范围。拆分职责或增加数据入口时，可按[群集部署](cluster-deployment.md)配置节点。单主控群集由主容器连接所选元数据库，多控制节点群集由各 control 连接 PostgreSQL。部署密钥由主控持有，各进程使用独立 data 目录。远端节点首次通过管理端口（默认 9002）读取签名宣告，随后通过宣告的节点端口（默认 TCP 9003）建立双向认证连接。以下单容器部署命令在源码根目录执行。

单容器在进程内调度任务、保护活动读写并限制存储并发。任务、配额、上传确认和恢复状态持久化在数据库中。

## 构建镜像

```sh
./build.sh
```

默认构建 Debian slim 镜像 `wxwmoe/mokyu`，并生成对应项目版本标签。可用 `./build.sh --alpine` 构建 Alpine 镜像，标签为 `:alpine` 及带 `-alpine` 后缀的版本号；`--no-cache` 禁用构建缓存。

构建会安装并编译 Vue 静态资源，再嵌入 Rust 二进制；运行不需要 Node.js。`--api-only` 省略内嵌前端，标签为 `:api` / 版本号加 `-api`；与 `--alpine` 组合使用 `:alpine-api` / 版本号加 `-alpine-api`。仓库不包含构建后的镜像。

Rust 构建还需要 `protoc`，由 `src/rpc/proto/node.proto` 生成节点 RPC 消息类型。两个 Dockerfile 均在构建层安装；运行镜像不需要 Protocol Buffers 编译器。

可压缩的内嵌资源同时保存 gzip、Brotli 和 Zstandard 构建产物，按 `Accept-Encoding` 的 q 值选择，同权重时依次优先 zstd、br、gzip、identity。未提供或为空时返回原始表示；原始 ETag 为强标签，压缩变体使用同值弱标签，并发送 `Vary: Accept-Encoding`。公开 OpenAPI JSON 使用有界流式压缩，其余管理 API 保持原有响应与缓存策略。

启用存储的 `http_compression_enabled` 时，公共 Web 和匿名 S3 对象可流式协商这三种编码，签名请求保持原始表示；收益、ETag、Range 和条件请求规则见 [S3 兼容性](s3-compatibility.md#公共响应压缩)。编码与普通磁盘缓存填充共用现有工作内存预算，额度不足时优先保证原始读写。压缩收益通过有界内存队列回写，重启或停机可丢弃待学习统计；`cli status` 的 `http_compression` 展示 pending/written/dropped/failed 计数。

示例配置通过 `instance.response_cache_size = "64MiB"` 启用热门完整正文的进程内缓存；省略该项或设为 `0B` 时关闭，配套内存和 pack 预算见[配置参考](configuration.md)。Web 与匿名 S3 按不可变内容及编码共享正文，签名 S3 在鉴权后复用原文；默认逐请求检查当前权限与逻辑映射，所选表示命中时不重新读盘或编码；目标编码未命中但原始正文可用时，只执行响应编码。后端 profile 的 `public_cache_validation=background` 可为匿名 S3/Web 复用有硬期限的公开快照，跨节点撤销权限存在明确的有效期窗口，配置与限制见[配置参考](configuration.md)。没有符合当前策略的可复用正文时，重新取得来源保护。候选只在完整读取并校验后发布，取消、超限或内存不足时放弃填充。重启会清空缓存，无需备份；`cli status` 的 `response_cache` 区分存活字节、构建额度、淘汰后仍被响应持有的字节以及 `validated_hits`（通过快照校验的正文复用，包含编码输入）。

独立前端使用 [web](../web/README.md) 的 `dist/`，将 `/api/v1/` 同源反代至管理端口，只有前端页面使用 SPA fallback。管理 Origin 必须是浏览器实际访问的地址；管理 API 不应缓存，也不使用桶的 CORS 规则。首次设置、头像与安全头要求与内嵌部署相同。

下文使用默认镜像。[Compose 示例](../compose.yaml) 使用随源码维护的版本标签；选择 Alpine 时需相应调整服务的 `image`。

## 准备配置并启动

以下步骤用于首次部署；已有部署使用[升级流程](#升级与数据库迁移)。

1. 在仅管理员可进入的宿主机目录内准备配置和密钥。Compose 会创建缺失的 `./data`，Mokyu 首次启动时初始化空数据目录。

   ```sh
   mkdir -p config/secrets
   cp config.example.toml config/config.toml
   docker run --rm wxwmoe/mokyu tool keygen > config/secrets/postgres-password
   docker run --rm wxwmoe/mokyu tool keygen
   ```

2. 编辑 `config/config.toml`：

   | 配置 | 填写内容 |
   | --- | --- |
   | `database` | 主机、端口、数据库和用户；删除示例 `password`，启用 `password_file = "secrets/postgres-password"`，与 Compose 共用密码文件 |
   | `instance` | 将上一步输出的部署密钥填入 `deployment_key`，按需调整监听地址、数据目录和资源预算 |
   `instance.deployment_key` 仅配置在单容器/control，同一部署保持不变。data/worker/node 使用独立节点配置，见[群集部署](cluster-deployment.md)。首次启动后按[初始化与接入](#初始化与接入)创建区块密钥并绑定后端。密钥材料只在数据库中保存加密副本，CLI 和 Web 永不返回明文。完整字段和资源限制见[配置参考](configuration.md)。

3. 确认容器可以读取配置和密码文件后启动。`./config` 只读挂载，宿主机上传的 `root:root` 配置文件可用 `0644`，其目录须允许运行用户进入。普通部署缺少配置或所需密钥时会报告错误并退出。

   ```sh
   docker compose up -d --wait
   docker compose ps
   docker exec mokyu mokyu cli status
   ```

网关以非 root 用户运行，已有数据目录须保持可写。PostgreSQL 在独立容器中使用命名卷，CLI 通过本机 control HTTP 入口执行。

### MySQL / MariaDB 单容器模式

设置 `[database]` 的 `type = "mysql"`，复用 `host`、`port`（默认 `3306`）、`name`、`user`、密码和 SSL 字段。自行准备 MySQL 8.0.19+ 或 MariaDB 10.6.3+ 空库与具备建表、索引和迁移权限的用户；程序自动识别服务器，数据表由 Mokyu 初始化。示例 Compose 使用 PostgreSQL 18，选择 MySQL/MariaDB 时替换数据库服务及其持久卷。`innodb_flush_log_at_trx_commit` 必须为 `1`。新部署建议使用仍在维护的稳定版或 LTS 的最新补丁。

MySQL 启用 binlog 时，初始化和涉及触发器的迁移需要符合服务器的触发器创建权限。请在维护窗口由 DBA 授权，建表完成后收回临时权限。日常连接可限定在本部署的库和主容器来源地址。[MySQL 触发器权限](https://dev.mysql.com/doc/refman/8.4/en/create-trigger.html)

MySQL 和 MariaDB 可以用存储过程加速带分隔符的 S3 目录列表。数据库账号有 `CREATE ROUTINE` 权限时，Mokyu 会在启动时创建该过程。运行账号有 `EXECUTE` 权限即可使用，权限受限时会逐目录查询索引。存储过程缺失或权限不足后，Mokyu 会在五分钟后重新尝试调用。

MariaDB 的业务连接会复用预处理语句，减少连续写入时重复准备 SQL 的往返。每条连接最多缓存 256 条。启动时，Mokyu 按服务器 `max_prepared_stmt_count` 的一半和配置的连接数计算上限。同一数据库服务器部署多个 Mokyu 实例时，应合计各实例的用量。

一个 MySQL 或 MariaDB 库由一个主容器独占。主容器启动时取得连接级锁，锁连接丢失时退出。单容器可使用 local 或 S3。在单主控群集内，桶后端可使用 S3 或原生存储群集。远端 data、worker 和 node 通过已认证的直连 TCP 接入。

### SQLite 单容器模式

将配置的数据库段替换为：

```toml
[database]
type = "sqlite"
# path = "/data/mokyu.db"
```

保留 `[instance]` 的部署密钥、监听和资源设置，将 `/data` 挂载为可写的本地持久目录。无需数据库服务；使用示例 Compose 时删除 `postgres` 服务、网关对它的依赖及数据库专用密码挂载。主容器以 `mokyu` 启动。切换到单主控群集后，远端节点使用自己的目录、独立配置和 `control_url`。SQLite 文件仅挂载到主容器。

数据库及 WAL、本地暂存应纳入一致备份。不要在运行时移动、覆盖或删除数据库及锁文件，也不要让多个容器共用同一文件。载荷存储仍可使用 local 或 S3；选择 SQLite 不代表对象内容全部存入数据库。连接池、文件系统和权限要求见[配置参考](configuration.md#database)。

### 更换数据库类型

数据库类型之间没有自动迁移。新建目标部署，通过两端 S3 接口复制逻辑对象，并重建账户、权限、密钥和运行配置。对象和管理资源 ID 只在各自部署内有效，不承诺保留旧 ID；修改 `database.type` 或复制底层载荷不能转换数据库。不要将数据库导出文件直接导入另一种数据库。

## 初始化与接入

首次打开管理页可创建管理员：先运行 `docker exec mokyu mokyu cli setup token`，把本次输出的 token 填入页面。token 只保存哈希并在一小时后失效；也可直接使用 CLI 创建管理员。账户设置支持语言、外观、可选 Gravatar、改密和会话撤销。

```sh
docker exec -it mokyu mokyu cli user create admin
docker exec mokyu mokyu cli key create main block
docker exec mokyu mokyu cli storage create primary local --init --key main
docker exec mokyu mokyu cli bucket create media
docker exec mokyu mokyu cli cred create media
```

`storage create primary local` 使用默认路径 `/data/storage`，`--key main` 为后端绑定刚创建的区块密钥。创建桶前须先创建存储。也可以在 Web 或 CLI 中创建 S3 存储，所需字段和核对规则见[存储命令](cli-reference.md#存储)。

`cred create` 仅在创建时返回 secret，请将凭据保存到应用的私有配置。需要给桶绑定自定义域名时，可运行 `docker exec mokyu mokyu cli domain set media.example.com media`。不同应用可使用独立逻辑桶、凭据和域名。同一存储内跨桶去重，跨存储不去重。

上述在线操作也可在管理页面完成。默认无需启用项目管理；多个应用团队需要分权时，再创建项目与普通成员，并设置桶范围、应用密钥和逻辑额度，见[管理指南](management.md)。

S3 客户端使用网关 endpoint、逻辑桶和生成的凭据，签名 region 与 runtime `requests.s3_region` 一致。寻址、ACL 和上传限制见[S3 兼容性](s3-compatibility.md)。反代配置见[Nginx 示例](../nginx.example.conf)，需替换域名、证书和上游。

示例禁用 Nginx gzip，并将 `Accept-Encoding` 传给 Mokyu。`Content-Encoding`、`Vary`、`ETag` 和 `Cache-Control` 随响应透传。额外安装的 Brotli、Zstandard 或 gunzip 过滤器也应在这些入口关闭，避免二次转换。客户端的 TLS 和 HTTP/3 由反向代理终止。Mokyu 的 S3、公共读和管理入口（默认 9000–9002）支持 HTTP/1.1 与明文 HTTP/2（h2c prior knowledge），示例使用 `proxy_http_version 2` 回源。节点运行 RPC 通过 TCP 直连宣告的节点地址。使用包含 HTTP/2 模块的 Nginx 1.30.6+ 或 1.31.7+，并持续安装对应分支的安全补丁。[HTTP/2 回源](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_http_version)、[安全公告](https://nginx.org/en/security_advisories.html)

本地 raw 的匿名 S3/Web GET 可交给 Nginx 或 Apache 读取只读目录，完整初始化和回退配置见[SQLite 与本地代理交付](local-nginx-deployment.md)。通用 Nginx 示例中的 `mokyu_control` 还提供可选的有界面板资源缓存，只缓存哈希资源的公开 immutable 成功响应；启用时取消两个标记块的注释并准备可写缓存目录。页面、管理 API、固定文件名和缺失资源不缓存，压缩变体继续按 Vary 区分。

## 日常维护

```sh
docker logs --tail 100 mokyu
docker exec mokyu mokyu cli status
docker exec mokyu mokyu cli gc status
docker exec mokyu mokyu cli cleanup status
docker exec mokyu mokyu cli task list
```

服务会定期回收远端载荷、取消过期上传并清理数据库历史。管理页可查看容量、清理结果及到期积压。`mokyu cli cleanup status` 显示当前历史保留期，任务和审计记录的保留策略可在 `maintenance` 分组中调整。远端区块保留期和数据库恢复窗口各自配置。[运行设置](configuration.md#runtime-设置)

保持 PostgreSQL autovacuum/ANALYZE 启用。普通 DELETE/VACUUM 释放的空间通常供数据库复用，不会立即缩小磁盘文件；项目不自动执行 `VACUUM FULL`。

PostgreSQL 初始化会安装 `pg_trgm` 和 `pgcrypto` 扩展，数据库用户须具备相应权限。首次启动前保留空库，不要预先导入表或安装扩展。目录索引随结构初始化完成，服务启动后即可搜索、筛选和排序。为索引预留数据库磁盘空间，长路径和大量对象会增加占用。

需要验证数据时，手动运行[完整性巡检](cli-reference.md#完整性巡检)。存储中未索引区块仅在管理需要时使用[清查命令](cli-reference.md#存储清查)。

### 补齐无引用区块的回收标记

若数据库中存在 `ready`、无引用且 `unreferenced_at` 为空的遗留区块，先启用维护模式并等待活跃操作排空，再运行 CLI：

```sh
docker exec mokyu mokyu cli maintenance enable
docker exec mokyu mokyu cli gc mark-unreferenced
```

命令取得数据库锁，只补时间标记，不访问存储；退出维护后，区块按正常 GC 宽限回收。有引用的区块和已有时间标记保持不变。

## 备份材料

项目不代替部署环境备份存储区块或区块包。PostgreSQL 可使用 pgBackRest 备份数据库/WAL；MySQL 使用支持 InnoDB 一致备份的工具，并按恢复需求保留 binlog。配置和载荷可使用 restic 等备份工具。

| 材料 | 恢复用途 |
| --- | --- |
| 数据库一致备份及相应恢复日志 | 对象索引、权限、引用和上传状态 |
| 配置、`instance.deployment_key` | storage 身份、解密数据库中的历史区块密钥及客户端凭据 |
| 仍存在的存储区块和区块包（包括本地存储目录或 S3 命名空间） | 实际对象内容 |
| `instance.data_path/pending` 的一致快照 | 未完成 Multipart、接收文件及待上传唯一副本，与数据库恢复点一致保存 |
| 各群集节点的 `instance.data_path/node.json` | 节点身份及所属本机任务的恢复 |

上传缓存默认开启，成功响应可能表示数据库和本地文件已持久，远端存储尚未收到。本地磁盘丢失可能丢失这些已确认数据。`instance.data_path/cache` 可重建、无需备份；pending 文件不能丢弃。

建立恢复点可选择：

1. 进入维护模式、等待活跃写入排空，显式运行 `cli cache flush --wait` 并确认成功、`cli cache status` 无积压；停止网关，再备份数据库、配置和必要的 pending 数据。等待超时只结束 CLI 等待，凭返回的 task_id 检查服务器任务；不能将超时或正常退出的尽力排空视为备份屏障已完成。
2. 停止写入并取得数据库、配置和 pending 数据的一致快照。

排空只保证该恢复点，不保证此前任意 WAL 时刻：旧数据库可能引用后来已淘汰的本地来源。任意 PITR 还需匹配的数据历史，或关闭提前本地确认并遵守存储 GC 保留窗口。仅备份配置不能恢复本地唯一数据。

SQLite 优先在停止 Mokyu 后备份整个数据库目录；若存在 `mokyu.db-wal`，必须与数据库文件一起保留，不要只复制正在使用的 `.db`。在线备份须使用 SQLite 的一致备份接口或 `VACUUM INTO`，并另行保证 pending 和载荷属于匹配的恢复点。自动 WAL checkpoint 不等于备份；不要手动删除 WAL。

**可恢复时间同时受数据库备份及恢复日志、存储 GC 和密钥保留限制。** 旧数据库引用的区块若已被回收，无法仅凭数据库或密钥重建。

## 恢复步骤

1. 停止所有会写同一数据库或存储范围的网关，保留现场，核对备份所属部署。
2. 恢复数据库、配置和全部历史密钥；一并恢复该恢复点依赖的 pending 快照和节点身份。只有确认恢复点不存在待上传或未完成 Multipart 引用时，pending 才可以为空；cache 可以不恢复。
3. 保持恢复数据库对应的 `instance.deployment_key` 不变。单容器使用 `mokyu --maintenance` 启动（Compose 临时设置 `command: ["--maintenance"]`）；群集先只启动 `mokyu control --maintenance`。启动过程先持久化维护状态，再恢复上传和任务，确认 `cli status` 的 `maintenance=true`。不要先正常启动再开启维护。
4. **生成新的实际区块写密钥**：用 `cli key create NAME block` 创建，再对每个存储执行 `cli storage key set STORAGE NAME`，保留历史读密钥。需要把存量编码全部切换时，再显式运行 `storage rewrite`。数据库 ID 可能回滚；只改名称或日期不能防止 nonce 重用。完成这一步前不要执行缓存 flush、运行会重新编码区块的维护任务或恢复写入。
5. 确认 `cli status` 的 `maintenance=true`，核对 storage 身份、历史密钥、旧对象和 Range 读取；可运行巡检。清桶任务会保持暂停，须在核验并退出维护后显式恢复。缺失 multipart 尾部的未完成上传需重传，已发布对象不依赖该目录。
6. 如需清理恢复点之后遗留的未知区块，保持维护并排空活跃操作，先[预览存储清查](cli-reference.md#存储清查)，核对后再确认执行；并非每次恢复都需清查。
7. 移除 Compose 的临时启动参数，再用 `cli maintenance disable` 恢复写入；验证新上传和旧对象读取。存储切换 current key 后仍应保留历史 key。

### 通过元数据日志恢复存储桶

新部署添加托管后端时，填写原 S3 连接，或在单容器中挂载原本地目录并填写相同前缀。Mokyu 先用当前部署密钥解锁日志，需要时再输入原部署密钥。预览显示已确认的桶、对象数和逻辑容量。本地未封存段可直接参与预览。

预览和导入会在执行进程的临时目录建立 SQLite 索引，逐对象读取当前恢复点。大桶需要为索引预留本地磁盘空间。索引随本次操作结束释放，重试时从已确认的恢复点重新生成。

导入时，worker 按批提交对象映射和进度。进程重启后从最近已提交的对象键继续，全部映射就绪后一次发布整桶。

选定桶和目标项目后，可以复制到另一个托管后端。要原地接管，请先停止原部署的写入，再确认独占来源。接管会轮换写入代次，后续写入使用新部署的密钥保护日志。恢复范围包括桶、对象映射及读取正文所需的历史区块密钥。用户、访问凭据及运行配置按新部署设置。

如果同一部署已经把所选数据的物理标识登记在另一个后端，恢复任务会在接管前报告冲突。原后端保留原写入代次。

## 升级与数据库迁移

启动先取得初始化/迁移锁，再检查数据库。空库直接执行 `src/model/backend/{postgres,mysql,sqlite}/schema.sql` 中的当前结构和初始数据，不执行历史迁移 SQL；MariaDB 使用 MySQL 后端的快照。完成后，在同一事务中写入 `mokyu_meta.schema_version` 和快照覆盖的原迁移版本、校验和。

非空库必须具有合法的 `mokyu_meta.schema_version` 和匹配的完整迁移历史。已有版本通过迁移前检查后执行后续迁移；当前版本只校验、不重复初始化。版本缺失、非法、超出支持范围或历史不匹配时终止启动。已有空表、只有 `_sqlx_migrations` 的库也属于非空库；程序不会据此猜测版本或自动重建。

1. 保留当前镜像，并按上面的方式排空或一致备份待上传数据，同时保留数据库、配置、密钥及必要的 pending 数据。
2. 停止网关，构建目标源码的镜像，保留现有数据库、data 和存储配置。
3. 启动新镜像。服务先取得独占锁、校验迁移文件并执行待应用 SQL，全部成功后才启动 HTTP、GC 和上传恢复。
4. 检查日志、`cli status`、旧对象及新上传。普通升级不回滚序列，无需换写密钥；恢复数据库时必须遵循上面的换密钥步骤。

PostgreSQL 和 SQLite 的新装及各次迁移在事务中执行；失败或中断后修正原因再重启。MySQL/MariaDB 的 DDL 隐式提交：新装中断可能留下部分表，但不会留下有效版本；再次启动会拒绝，确认这是未投入使用的新库后，由管理员重新提供空库。已有版本的迁移历史包含失败记录时，需先恢复或修复数据库。程序不会自动清库。

已成功的迁移不重复执行。不要修改已发布迁移或迁移历史。快照与编号迁移必须同步维护，并通过新装与完整历史链的结构、初值一致性测试；快照不能作为已有库的升级脚本直接执行。涉及索引构建时，应为大库预留启动时间和磁盘空间。

程序不自动降级数据库。回退需按恢复流程还原升级前的一致备份，并确认相关存储区块仍存在。各后端的迁移 SQL 见 [PostgreSQL](../src/model/backend/postgres/migrations)、[MySQL / MariaDB](../src/model/backend/mysql/migrations) 和 [SQLite](../src/model/backend/sqlite/migrations)。

打包功能默认开启，维护改写期间新旧载荷并存，旧载荷满足 GC 宽限和最低存储期后删除；为临时空间和 S3 请求预留预算。停用时设置 `pack.enabled=false`，历史数据仍可读。需要消除历史包时，先运行 `maintenance pack-creation stop` 并等待准备中的包收尾，再执行 `pack unpack --all` 的预览与确认操作；Web 整理工作台提供相同流程。

## 只有物理后端时导出对象

即使原服务和业务数据库都不可用，只要源后端保留了桶已发布的元数据恢复点，就可以用 `mokyu dump` 建立独立的 SQLite 对象索引。建库需要源后端的读取权限和能解锁该后端的部署密钥。有了索引即可离线列举和预览，导出时再从后端读取对象内容。[导出到本地或 S3](dump.md)

## 单主控群集的恢复

保留主容器的数据库、部署密钥及持久目录。用同一个身份启动唯一主容器后，远端节点重新建立会话。检查旧任务的确认状态、活动读取及各节点 pending 的排空情况，再恢复业务流量。模式切换和退役顺序见[单主控群集](cluster-deployment.md#单主控群集)。
