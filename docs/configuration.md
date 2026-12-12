# 配置参考

默认配置路径为 `/config/config.toml`。单容器与 control、data/worker/node/relay、storage 各有对应模板。远端角色从 `[instance]` 读取 `control_url`，使用本机 `node.json` 验证 control 宣告，再经节点端口同步管理设置。部署密钥和数据库连接配置只交给单容器或群集主控。[主容器配置](../config.example.toml) · [远端节点配置](../config.node.example.toml) · [存储节点配置](../config.storage.example.toml)

未知字段、错误类型、超范围数值和无法满足本机内存预算的配置会拒绝启动。保存需要重启的字段时只显示 `restart_required`，新值不会阻塞请求，也不会在当前进程中假装已经生效。

## database

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `database.type` | `postgres` | 数据库类型：`postgres`、`mysql` 或 `sqlite` |
| `database.host` | 服务端数据库必填 | PostgreSQL/MySQL 主机或容器服务名；SQLite 不使用 |
| `database.port` | PostgreSQL `5432`、MySQL `3306` | 服务端数据库端口；SQLite 不使用 |
| `database.name` | 服务端数据库必填 | PostgreSQL/MySQL 数据库名；SQLite 不使用 |
| `database.user` | 服务端数据库必填 | PostgreSQL/MySQL 用户名；SQLite 不使用 |
| `database.password` / `database.password_file` | 服务端数据库二选一 | 直接密码或密码文件；SQLite 不使用 |
| `database.ssl_mode` | `prefer` | PostgreSQL/MySQL 的连接 SSL 模式；MySQL 支持 `disable`、`prefer`、`require`、`verify-ca`、`verify-full`，SQLite 不使用 |
| `database.path` | `instance.data_path/mokyu.db` | SQLite 数据库文件；其他类型不使用 |

| 数据库 | 单容器 | 单主控群集 | 多控制节点群集 |
| --- | --- | --- | --- |
| PostgreSQL | 支持 | 支持 | 支持 |
| MySQL / MariaDB | 支持 | 支持 | — |
| SQLite | 支持 | 支持 | — |

最低支持 PostgreSQL 18、MySQL 8.0.19、MariaDB 10.6.3。MariaDB 使用 `type = "mysql"` 和相同连接字段，由程序自动识别。MySQL/MariaDB 使用 InnoDB，要求 `innodb_flush_log_at_trx_commit=1`。低于最低版本时，启动会在执行迁移前拒绝。SQLite 随程序编译，无需单独安装数据库服务。

最低兼容版本不代表推荐部署版本。新部署建议选择仍在维护的稳定版或 LTS，并安装该系列最新补丁。

单主控群集由主容器独占元数据库，SQLite 文件仅挂载到主容器。多控制节点群集由 control 连接 PostgreSQL。data/worker/node/relay 从 `instance.control_url` 读取 control 宣告，再通过节点端口调用 RPC，数据库不必向这些节点开放。Mokyu 不执行 PostgreSQL 故障转移，数据库高可用由部署环境提供。

SQLite 使用 WAL、外键和默认 FULL 同步，数据库及其 `-wal`、`-shm` 文件必须位于可写的本地持久文件系统，不支持网络共享盘。默认文件是 `/data/mokyu.db`；新建数据库和锁文件权限为 `0600`，新建父目录为 `0755`。一个数据库文件只允许一个 Mokyu 实例，符号链接按实际路径识别，数据库硬链接被拒绝。文件被替换或运行锁丢失时进程退出。

SQLite 将 `instance.database_connections` 中的一个连接用于串行写入，其余用于只读查询；设置为 `1` 时读写共用一个连接。更高的连接数不增加同时写入的事务数。

SQLite 单主控群集要求 `io.sqlite_synchronous = "full"`，使模式修订、节点凭据撤销和对象发布在答复前同步到 WAL。先在单容器保存 FULL 并重启，使写连接实际生效，再切入单主控。回到单容器后可重新选择同步档位。

SQLite 的运行设置 `io.sqlite_synchronous` 可选 `full`（默认）、`normal`、`off`，保存后重启生效。NORMAL 在断电或系统崩溃后可能丢失已提交事务，OFF 还可能损坏数据库；影响整个元数据库，包括配置、凭据和对象映射。初始化与迁移始终使用 FULL，完成后才按保存值创建运行连接池。NORMAL 下加密 nonce 的预留仍以 FULL 提交；已有任何加密预留的数据库不能设置 OFF，OFF 生效或等待生效期间拒绝新的加密预留。恢复加密写入需保存 FULL/NORMAL 并重启。面板的 `database.journal_mode` 和 `database.synchronous` 显示实际连接读取值；后端存储设置不会修改此选项，其他数据库不提供它。

## replica_database

可选的 PostgreSQL 物理从库，仅由 control 查询节点公共读取的后续映射页。省略整节时不创建从库池或探测；此项限 PostgreSQL 多控制节点群集的 control。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `replica_database.host` | 配置该节时必填 | 从库入口，不继承主库主机 |
| `replica_database.port` | 主库端口 | PostgreSQL 端口 |
| `replica_database.name` | 主库数据库名 | 显式填写时必须与主库相同 |
| `replica_database.user` | 主库用户名 | 可使用独立只读账户 |
| `replica_database.password` / `replica_database.password_file` | 主库凭据 | 二选一；显式设置 user 时必须同时提供其中一项；可以只覆盖密码 |
| `replica_database.ssl_mode` | 主库 SSL 模式 | 沿用所选 TLS 模式；verify-full 验证从库主机名 |

此节不接受 `type`、`path` 或未知字段。密码文件相对于配置文件所在目录解析。只读账户需要连接数据库、使用 schema 和读取 `mokyu_meta`、`stream_leases`、`node_reads`、`streams`、`extents`、`chunks`、`chunk_encodings`；应用不需要复制管理或超级用户权限。主从初始化、复制和故障切换由部署环境管理。

最小配置为 `[replica_database]` 下设置 `host = "postgres-replica"`。从库故障或身份校验失败不阻断健康主库，读取自动回退；具体一致性边界见[群集部署](cluster-deployment.md#可选-postgresql-从库)。配置重启生效。

## instance

所有角色可选 `instance.region`，用于实例拓扑，独立于 S3 桶地区。省略时不声明地区，修改后重启生效。

单主控、多主控、relay、data、node 和 storage 分别配置自己的 `instance.node_url` 和 `instance.listen_node`。例如，日本 data 在 `0.0.0.0:9003` 监听，宣告 `tcp://jp-data-1.internal.example:9003`，并将 `instance.region` 设为 `jp-tokyo`。给 S3 后端选择这个中转地区后，其他节点可凭 control 授权直接传送失败分片。单容器可省略节点地址，独立 worker 可省略这两项，只主动连接其他节点。需要其他节点连入时，两项一起配置。

如果希望本机优先走内网，可以在容器的 `/config/hosts` 写入 `10.24.0.8 jp-data-1.internal.example`。本机 Mokyu 会优先通过 `10.24.0.8:9003` 连接这个节点，并按原先宣告的身份验证对方。默认文件不存在、没有匹配的主机名或内网连接失败时，Mokyu 会尝试系统解析。这个设置只用于本机连接 `node_url`。9002 发现和 S3 后端仍使用原有的解析方式。

每行填写一个 IPv4 或 IPv6 地址及对应的主机名，支持 `#` 注释。要使用其他文件，可设置 `instance.node_hosts`。相对路径从主配置文件所在目录计算，启动时必须能读取指定的文件。运行中可以替换文件，格式有误时会继续使用上一份有效映射。

节点间连续传输区块或文件时，同一条数据连接上的流可共享最多 4 MiB 的额外接收窗口，减少跨地区传输中等待对方回执的时间。控制连接使用独立的窗口。

受管理的 S3 后端可在存储策略中设置 `relay_region`，留空时使用直传。该字段填写上面宣告的 Mokyu 地区名。后端原有的 `region` 填写 S3 签名地区。CLI 通过 `mokyu cli storage profile show` 和 `mokyu cli storage profile set` 读取和保存同一项策略。

后台排空和同步写入通常优先直传。连接重置、超时或传输停滞时，发送节点可用剩余重试次数切换到中转。即使 S3 最终返回成功，实际上传耗时持续过长或单次明显变慢时，后续请求也会优先走中转。两条线路共用重试预算。S3 的权限拒绝会直接返回，限流遵守后端的退避时间。

发送节点分别观察直传 S3 的上传耗时和到中转节点的 9003 请求耗时。评估直传速度时取至少 16 KiB 的 PUT 作为样本。对于至少 8 MiB 的 PUT，若 60 秒内连续两次传得过慢，即使中间有较小的请求快速完成，后续上传也会优先走中转。期间只要有一次至少 8 MiB 的 PUT 耗时达标，就会清除上次慢传记录。切换到中转时，节点会唤醒后台上传队列，让已到重试时间的载体尽早走新线路。

这类 PUT 触发中转后，节点优先选取 16 KiB 至 1 MiB 的实际 PUT 试走直传。如果超过 1 MiB 的 PUT 持续经中转，且至少 24 秒没有合适的小 PUT，节点会向 S3 直传一个 256 KiB 的临时 Multipart 分片，随即取消上传。每个发送节点对同一后端一次最多试传一个分片，空闲时不发起试传。判断小 PUT 是否达标时，节点会参考最近十分钟内直传到该后端、载荷大小相近的请求耗时。连续两次上传耗时达标后，所有大小的请求恢复优先直传。大小按单次 S3 请求计算，Multipart 按每个分片计算。

客户端的成功确认遵循该后端的写缓存和发布策略。开启磁盘读缓存后，中转节点可以顺带缓存经过它的完整对象 PUT，以及后台排空时已校验的 Multipart 分片。前台 PUT 要与 control 上的写入操作、物理来源、长度和摘要相符。缓存空间不足或写盘跟不上时，优先转发当前请求。

接收节点先预留传输名额，再接收正文。有近期上传样本时，它按实测速率限制同时在途的字节数。即使一件对象超过当前窗口，空闲接收节点也能接下它。接收端报告繁忙时，本次上传可在发送正文前改走直传。发送方保留对公网线路的测速结果，短暂退避后，后续上传可以再次使用这个中转节点。

通过中转策略新建完整对象、独立区块或单次 PUT 的区块包时，Mokyu 使用条件写入。成功回执丢失后，先用 HEAD 核对该次写入的标识和长度。确认已落盘的正文可以直接记为成功，避免在已启用版本控制的 S3 桶里重复生成物理版本。

配置中转地区后，当该地区的 data 或 node 缓存了一份完整、校验通过的待传对象，它可以向 control 领取等待上传或重试的任务。节点先保护本地缓存，control 再授予执行租约。原节点的待传文件保留到后端确认写入。

启用分块后，中转地区的节点还可以用完整缓存领取尚未开始的分块任务，按后端存储的设置去重、压缩、加密和打包，减少跨地区重复传输。已经开始的任务不会转交。接手失败时，原节点可以用本地待传文件继续处理。

后台通常会等待分块完成，避免把同一份数据既作为完整对象上传，又打包上传。待传时间达到 `write_backlog_max_age` 或节点开始排空时，原节点仍可先将完整对象写入后端。

只读过部分视频时，如果本机缓存的已校验页覆盖某个完整的 S3 Multipart 分片，中转节点也可以直接向 S3 上传这一片。原节点继续管理上传编号、其余分片和最终确认。缓存只覆盖分片的一部分时，仍按原有线路传输。

正在推进的单次 PUT 会继续传输。大型对象在确认当前 Multipart 分片后可以交给附近节点，沿用同一上传编号和分片大小。control 在任务中记录上传编号和已确认分片的回执摘要。接手续传时，Mokyu 核对 S3 分片清单、本地内容和回执。回执丢失时也可用 S3 返回的分片 SHA-256 核实内容，无法核实的分片才会补传。接手节点不可用时，原节点仍可从已确认的位置继续。

原生 Multipart 在完成时还会核对最终对象的长度和每片内容。公网中断时，发送节点可通过中转读取本次已冻结清单对应的物理对象，完成校验后再发布。校验期间，日本到香港的回程也会产生流量。

排查线路时，可在发送和接收节点启用 `RUST_LOG=info,mokyu::s3::upload=debug`。发送端的 `route=direct` 和 `route=relay` 标明每次尝试所选的线路。接收端的 `route=relay_egress` 记录发往 S3 的字节数、耗时和状态码。核对跨区流量时，将发送端和接收端的计数按方向分别统计。

storage 必须配置 `storage_group`，`storage_purpose` 默认为 `primary`。启动和分组示例见[存储群集](storage-clusters.md#注册-storage)。

字段按“身份、监听、本机目录、上传缓存、连接池和资源预算”排列。主控使用 `instance.name` 注册。地区中继和其他远端节点的名称来自预创建身份。单容器省略名称时使用 `single`。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `instance.deployment_key` | 单容器和群集主控必填 | 用 `mokyu tool keygen` 生成的 64 字符部署密钥，同一部署使用同一把密钥。地区中继和其他远端节点使用各自的 `node.json` |
| `instance.control_url` | 地区中继和其他远端节点必填 | 首次发现 control 的 HTTP 或 HTTPS 地址。可填写域名、IPv4 或方括号内的 IPv6，可带端口。填写到主机或端口即可 |
| `instance.name` | 单容器为 `single` | 主控填写部署内唯一名称。地区中继和其他远端节点在 `cluster create` 时命名 |
| `instance.listen_s3` | `0.0.0.0:9000` | S3 监听 |
| `instance.listen_web` | `0.0.0.0:9001` | 公共读 Web 监听 |
| `instance.listen_mgmt` | 单容器、主控为 `0.0.0.0:9002`，其他节点为 `127.0.0.1:9002` | 管理 HTTP 监听。主容器提供管理界面和 CLI，启用群集时还提供节点发现。地区中继提供本机状态和首次发现，其他远端节点提供本机状态查询 |
| `instance.listen_node` | 按角色配置，例如 `0.0.0.0:9003` | 节点间原生 TCP 监听，与此节点宣告的 `instance.node_url` 配合使用 |
| `instance.data_path` | `/data` | 本节点目录，保存 pending、cache 和锁，群集角色另保存 node.json |
| `instance.data_limit` | 不设总上限 | `data_path` 内的磁盘总额度，包含目录内 local 后端、缓存、暂存、日志和数据库；需重启 |
| `instance.min_free_space` | `1GiB` | 本地文件写入后必须保留的空间 |
| `instance.multipart_limit` | 自动 | 节点本地 Multipart 暂存上限，单容器和群集均适用 |
| `instance.cache_size` | 自动 | cache 与 pending 的 chunks/raw 文件共用字节上限 |
| `instance.cache_entries` | 自动 | 本地缓存索引条目上限 |
| `instance.response_cache_size` | `0B` | 对象响应缓存的内存额度，包含正文、索引和公开元数据的扩充份额；公共读取与已授权的签名 S3 共用，示例显式设为 `64MiB`，省略或 `0B` 关闭；启用至少 `4MiB`，需要重启 |
| `instance.write_memory_size` | `0B` | 单容器本地 raw 与 S3 volatile 写缓存共享的内存额度。示例 `64MiB`，最少 `4KiB`，按 `4KiB` 向下取整，需重启 |
| `instance.upload_cache_size` | 自动 | 本地待上传暂存上限 |
| `instance.image_cache_size` | `256MiB` | 管理预览与公共图片处理共用的派生图像缓存上限 |
| `instance.request_connections` | 自动 | 本节点 HTTP/S3 请求连接池上限 |
| `instance.database_connections` | 自动 | 单容器/control 数据库连接池上限，control 至少 5；远端节点禁止配置 |
| `instance.database_read_connections` | 启用从库时 `min(4, max(1, database_connections / 4))` | control 从库池的独立上限；正整数，需同时配置 replica_database；不扣减主库预算 |
| `instance.cpu_jobs` | 自动 | 本节点压缩、哈希和加解密等阻塞计算预算 |
| `instance.stream_memory_budget` | 自动 | 数据流临时内存预算，不是 RSS 硬限制 |
| `instance.storage_read_slots` | 自动 | 本节点所有 storage 共享的读槽位 |
| `instance.storage_upload_slots` | 自动 | 本节点所有 storage 共享的上传槽位 |
| `instance.storage_control_slots` | 自动 | 本节点所有 storage 共享的控制槽位 |
| `instance.compression_idle_timeout` | `30s` | 本节点压缩上下文空闲回收时间 |

每个 HTTP 监听器都在各自端口接受 HTTP/1.1 与明文 HTTP/2（h2c prior knowledge），不使用 HTTP/1.1 Upgrade。TLS 由反向代理终止。每连接 HTTP/2 并发流限制为本机数据槽位数的 2–32 范围，首请求须在 15 秒内完成头部；签名路径和查询串保持原样。

`data_limit` 对单容器、单主控和群集的每个本机目录分别生效，不替代 `cache_size` 等子配额。目录内正式本地载荷和未完成写入共享总额，文件系统留空要求仍独立生效；目录外的 local 后端只受其所在盘留空限制，远端对象和内存正文不计入已用磁盘。内存中等待落盘的本地正文预留未来落盘额度，发布同一文件或复用硬链接不会重复扣额。启动时按实际分配空间盘点，稀疏空洞不按表观长度计费，reflink 按独立文件为后续写入保留空间。

受管载荷在写前领取额度，后台盘点核对删除、SQLite DB/WAL 和其他文件的变化，不在每次请求中扫描目录。盘点期间如果预留或用量发生变化，后台会提前停止本轮扫描。下次完整盘点成功后才更新用量基准，回收后的额度可能延后可用。`status` 的 `data_directory` 分别返回目录已用、受管预留和文件系统可用空间；未配置总额时不启用全目录盘点。SQLite 自主增长、外部进程和文件系统元数据并非写前拦截范围，需要所有进程都遵守硬上限时仍应配置文件系统 quota。降额到既有用量以下不会删除正式文件或 pending，新写等待释放空间。

省略 `request_connections` 和三个 `storage_*_slots` 时，服务按 CPU、内存、文件描述符和连接池自动计算保守但偏宽的本机预算。它们只限制本机；storage profile 则限制每个 storage 的总并发，单容器使用进程内队列，群集由控制面在元数据库中维护共享许可，节点通过 RPC 取得并续租。profile 热更新保留正在执行和排队的操作；降低上限后等待现有操作排空，提高上限则放行等待者。显式修改 instance 预算需要重启。

单容器模式下，普通 PUT 返回 `503 SlowDown` 时，可在请求高峰运行 `mokyu cli status` 查看 `upload_slots_available` 和 `data_slots_available`。写入名额取决于可用 CPU 和 `instance.stream_memory_budget` 能容纳的数据槽位数。使用 MariaDB 或 MySQL 时，可同时查看 `db_pool_idle` 和 InnoDB 行锁等待，区分连接紧张和写事务等待。

对象响应缓存显式启用后，从原有 pack 内存与工作区预算中划出，不额外增加总预算；control/worker 不启用正文缓存。额度不能超过进程内存的四分之一，并保留流式读写及默认 pack 所需空间。启用或增大前需确认剩余 pack 额度可容纳现有最大 pack 及各 storage profile；历史 pack 可能大于当前创建策略，因此默认不自动缩减它们的读取预算。每个正文的原始与编码长度均不超过总额度的 1/16 或 8 MiB，构建峰值最多占总额度的四分之一；索引、历史与构建元数据从 1 MiB 起计费，条目增多时从同一总额度按需扩充。完整读取重复访问后才尝试准入；命中过的正文在淘汰时再保留一轮，持续未使用的条目仍会被回收，各编码表示独立计费。目标编码未命中时可复用符合当前校验策略的原始正文进行编码，不必重新读取来源；仍使用既有编码并发和内存额度。淘汰后仍被发送响应引用的正文继续占额度；填充只做有界淘汰，无法释放足够额度时放弃本次填充，继续正常读取。

示例配置配合 Compose 的 Mokyu 容器 `1GiB` 内存限制，显式设置 `stream_memory_budget = "256MiB"`、`response_cache_size = "64MiB"` 和 `write_memory_size = "64MiB"`；PostgreSQL 容器内存另计。省略响应缓存或写入内存字段的配置仍关闭对应内存用途。默认压缩参数下，流式预算可提供 5 个数据槽位，实际预留约 `216MiB`，runtime/OS 预留 `256MiB`，pack 读取与工作区各自动分得约 `212MiB`。本地和 S3 后端的 `pack_max_size` 默认都是 `32MiB`，可在各自的存储配置中调整。节点根据区块大小、压缩工作区和输出缓冲计算所需内存。调整容器内存或组包大小时，应一并核对这些预算。

远端 `mokyu data` 和 `mokyu node` 省略 `instance.stream_memory_budget` 时，先按有效内存的四分之一计算。低于 512 MiB 时，会利用剩余空间提高到最多 512 MiB，同时给系统、写入内存、响应缓存和区块包保留额度，流式预算最多占有效内存的一半。流式预算越大，可同时处理的上传通常越多，实际并发还受 CPU 数量限制。单容器、单主控和独立 worker 默认仍取有效内存的四分之一。需要固定上传并发所用的内存时，可显式指定这个参数。

`mokyu data` 和 `mokyu node` 通常按每个可用 CPU 两个读取名额计算，上限受数据槽位数限制。为上传留足槽位后还有余量时，每个 CPU 最多可同时处理三个读取请求。跨节点读取待传文件时，前台请求可以在原有的 8 秒接入时限内等待空闲传输通道。当前连接有一半或更多通道在用时，节点会跳过额外的预读，按需读取后续内容。

CORS 策略在节点内按内容共享，额度在运行设置中配置，确认方式由后端读策略决定，详见 [CORS 共享缓存](#cors-共享缓存)。

写入内存从同一总预算划出，最多占进程内存四分之一，并保留 stream、响应缓存及默认 pack 的额度。raw 在已知长度且能一次领取完整额度时进入 RAM，未知或过大的长度沿用有界文件暂存；chunks 按完整区块领取。待上传唯一副本不参与淘汰，最后一个读取者释放正文后才返还内存，空对象至少计 `4KiB`。local、群集和 durable/buffered 不使用 RAM 提前确认；写内存为 `0B` 不影响既有流式工作区。

## Multipart 暂存

单容器模式可使用本地存储。`single_control`、`cluster` 模式将 CDC Multipart 尾块转存到创建上传时桶绑定的 S3 或 Mokyu 存储群集。每个上传会话在创建时固定暂存目标和尾块策略。以后更改设置只影响新会话。

群集的 `uploads.tail_upload` 默认为 `on_demand_timeout`。Part 尾块先在持有节点落盘，其他节点凭 control 授权从 9003 读取。尾块达到 `uploads.tail_upload_timeout`（默认 `600s`）且该会话没有正在上传的 Part 时，后台会将它转存到创建上传时绑定的桶后端。`on_demand` 允许长期保留在持有节点，主动准备下线时同样转存。`immediate` 在桶后端持久保存尾块后才确认。单容器按本地持久写入处理。唯一持有者暂时离线时，依赖该尾块的请求会返回 `503`、`Retry-After: 60` 和 `Cache-Control: no-store`。节点磁盘丢失后可重新上传对应的 Part。

## runtime 设置

runtime 设置保存在 `runtime_settings`。Web 使用固定表单，不提供任意 JSON 编辑器；CLI 可用 `settings get/set/reset` 完整管理。

| 分组 | 主要内容 | 作用范围 |
| --- | --- | --- |
| `web` | origin、cookie、session、Gravatar | 部署共享 |
| `requests` | 读写空闲超时、请求行为 | 部署共享，重启提示按字段显示 |
| `uploads` | 桶后端暂存字节上限、尾块落盘策略与等待时间、客户端空闲超时及活动上传限制 | 部署共享；群集 storage 共享 |
| `metrics` | storage/runtime/access 采样间隔、保留期和查询超时 | 部署共享 |
| `maintenance` | GC、清理、任务保留、审计保留和批量大小 | 部署共享 |
| `io` | `shutdown_flush_timeout`；SQLite 另有 `sqlite_synchronous` | 部署共享，重启生效；SQLite 同步设置作用于整个元数据库 |

runtime section 使用 revision 乐观并发。冲突返回当前 revision；重置恢复当前版本默认值。runtime 设置在启动时加载；保存后按各进程实际加载的修订提示重启，不进行热更新。

`io.shutdown_flush_timeout` 默认 `30s`，接受 `0s` 至 `30m`。正常退出在同一期限内等待前台 HTTP 请求结束并排空已确认的写缓存及本地缓冲文件；群集节点在排空期间保持上传和节点租约。缓存的 S3 Multipart 上传在分片确认后可以交给仍在线的原节点，或已确认持有完整缓存的中转节点。接手节点沿用原上传编号和已确认分片。没有可接手节点时，当前节点在剩余宽限时间内继续上传。`0s` 跳过等待，未完成来源留待重启恢复。超时日志记录待写条目、字节、最早创建时间和仍活跃的引用，诊断查询最多另用 1 秒。容器的停止宽限应大于此期限；强杀、断电和节点本地磁盘丢失不在正常退出保证内。

## storage profile

存储连接和所有后端行为都在 storage 创建/修改表单中配置。新建默认选择 S3；选择 local 或 S3 只切换未保存的草稿和差异预设，“载入预设”只修改草稿，取消不写数据库。保存已有 storage 时始终读取并核对 `mokyu.json`，空目标不能被编辑流程隐式初始化。 单容器维护状态支持完整搬迁后切换 local/S3 类型，要求上传、待写来源及后台任务已排空，并在保存后重启；步骤见[存储格式](storage-format.md#原始文件)。

同一 storage 的完整物理目录可由管理员搬迁；也可新建 storage，通过 Mokyu 复制/移动对象。保留根 `mokyu.json`、元数据相对键和载荷字节。切换本地与 S3 时，按目标后端的规则重新分目录，再保存连接。[物理路径](storage-format.md)

profile 是类型化字段，不是任意 JSON。字段包括：

- `file_delivery` 默认 `application`。开启 CDC 时使用应用流式交付。raw 本地存储可选 `x_accel_redirect` 或 `x_sendfile`，S3 存储可选 `x_accel_redirect` 交付服务节点的完整读缓存。代理交付须指定安全的绝对 `file_delivery_prefix`，应用交付的前缀为 null。代理模式关闭正文内存缓存，缓存未命中时由程序流式读取。[代理文件交付](local-nginx-deployment.md)
- `http_compression_enabled` 默认 true，控制应用对公共 Web 和匿名 S3 的 HTTP 响应压缩。代理交付时必须为 false，对象存储的区块压缩由 `compression_enabled` 单独控制
- `deduplication_enabled` 默认 false，仅控制 raw 的整文件去重；chunks 固定启用区块去重。更改仅影响新写入；关闭不会拆开已有共享文件；
- `write_durability` 仅单容器可选，默认 `durable`。`buffered` 等待 local chunks/raw 或 S3 写缓存写完文件并提交映射，后台再同步磁盘。`volatile` 可用于本地 raw 和开启写缓存的 S3。普通部署通过 `instance.write_memory_size` 分配额度，testing 默认使用预算内最多 64 MiB。本地 raw 的普通 PUT 在关闭去重、已知长度且不超过 8 MiB 时可从 RAM 确认，正文与文件余量均计费。其他请求及额度不足时走文件。普通预设的取值见下表。
- 最近的 buffered 写可能在系统故障时丢失，只在 RAM 中的 volatile 写可能在进程异常退出时丢失。SQLite 的同步设置独立生效。重启按原映射核验文件并隔离缺失来源。Multipart 分片、复制、迁移及显式排空沿用持久屏障。查看 `cli cache status` 的 `buffered_files.volatile`、`write_memory` 和 `fallbacks`，使用 `cli cache flush --wait` 等待排空。保存本地 volatile 策略的变更时会先等待在途接收并同步该后端的内存正文。
- `cors_cache_enabled` 默认 `false`，可在公共读严格验证时独立开启 CORS 后台缓存；`public_cache_validation=background` 时 CORS 缓存强制生效，沿用 `public_cache_refresh_interval` / `public_cache_max_age`，不额外同步查询确认。可靠预设关闭独立 CORS 后台缓存，缓存与吞吐预设开启。
- `public_cache_validation` 默认 `strict`，公开 Web 与匿名 S3 读取逐请求验证权限；设为 `background` 后可复用已验证的公开元数据，完整正文命中无需前台数据库查询。签名请求仍实时鉴权，条件请求、`Cache-Control: no-cache`、`Pragma: no-cache` 与校验和读取绕过权限快照。
- `public_cache_refresh_interval` 默认 `1s`，范围 `1s..60s`；`public_cache_max_age` 默认 `5s`，范围 `1s..5m`，刷新间隔不得超过最大有效期。期限以本次权威验证发起时间为基准，只有成功验证才能更新；访问、队列满和刷新失败均不能续期，过期必须前台验证。本机对象发布、权限和删除变更在确认前使该对象及路由别名的快照失效，其他对象与 CORS 桶关联继续复用；桶、域名、后端配置和来源变更会扩大失效范围。群集通过 NodeSession 通知使旧快照提前失效，并批量刷新仍驻留的元数据；通知不延长缓存期限，复查与硬过期仍按配置执行。其他节点在收到通知前仍可能返回期限内的旧权限或旧版本，需逐请求确认公开访问的存储应保留 `strict`。刷新间隔等于最大有效期时，普通命中不在到期前触发周期复查，通知仍可主动刷新；到期后的读取必须等待权威验证。
- `read_source_validation` 默认 `strict`，来源选择仍查询数据库；`background` 允许普通读取复用健康来源快照，`source_validation_max_age` 默认 `5s`，范围 `1s..5m`。单容器 raw 同时启用公开快照后，正文未缓存也可在两个期限内直接取得文件保护并读取；chunks 来源缓存独立有界，后台刷新失败不能延长期限。本机隔离与配置变更使快照失效，群集仍取得数据库读租约，pack 来源选择保持同步。写入引用、迁移、修复及完整检查不使用来源快照，文件长度、解密和摘要验证不因该选项关闭。
- `read_integrity` 控制普通 S3/Web 读取的额外摘要复核，默认 `inline`；`background` 先响应，再使用最多 4 个作业和共 8MiB 的读取分配做复核（按原分配容量计费，已计费的待写 RAM 继续持有原预算），额度或 CPU 忙、读取取消时可跳过；`off` 不做额外摘要复核。两者都可能返回尚未发现损坏的内容，文件长度、解压上限、加密认证及映射范围仍必须通过。维护检查、迁移、重建和新引用保持原有强校验边界。
- raw 在 `inline` 下先校验相交的完整校验页（新来源 256 KiB，旧来源 1 MiB），再交付该页的请求字节。`background` 与 `off` 的 Range 按精确缺口回源；完整 background 读取可以复核实际发送的全源字节。pack 后台复核请求涉及的完整区块，完整维护检查则读取整个 pack。后台队列在重启时释放。
- 对单一远端 raw 来源，显式 Range 长度不超过 1 MiB 时正常只需一次正文 GET。更长的 Range 及大对象整读按顺序流式交付，长连续区间以 8 MiB 为一段，单请求最多 16 路。每个在途段按长度预留缓冲，首页校验通过即可交付，后面的段可独立收完并归还后端名额。实际并发受读取名额、可用缓冲和 CPU 约束。关闭磁盘读缓存仍采用同样的范围和并发策略。
- 回源会核对响应范围、来源长度以及强 ETag 或对象版本。对可恢复的断流与队首停顿，SDK 和前台在同一请求内共用一次额外尝试，受既有重试配置和期限约束。raw 从缺失字节继续，严格模式在交付前校验完整页，区块和区块包以完整认证单元重取。持续故障发生在响应头发出之后时，HTTP 正文会中止。
- 未完成核验的整文件响应缓存仅能在原配置代次复用。后台失败或跳过时撤销复用资格，切回 inline 后按当前策略重新确认。部分 raw 磁盘缓存分别跟踪已写字节及已验证页，弱读取也可填充实际读取的区间。维护回填按冷访问接纳。`status.read_checks` 显示通过、失败、跳过、关闭、在途及内存占用，8 MiB 校验额度计入运行时预留空间。
- 热门路径的完整小对象覆盖 PUT 可在接收时预留正文缓存额度，发布成功后复用同一份接收数据；只异步核对当前映射，不重新读取文件，也不延迟 PUT 确认。只写未读的新路径、未知长度、超出单条上限及额度不足时跳过。候选最多16个，2s内未接纳则释放，失败/取消/no-store 不进入正文缓存。S3 RAM 写缓存与响应缓存共享接收分配，但分别持有写入和读取额度；排空后写额度不因读缓存仍在而滞留
- 公开元数据保留 runtime 预留内的基础 `1MiB` 额度；响应缓存超过 `4MiB` 的部分，其四分之一可供公开元数据按需扩充。扩充部分与正文共用响应缓存总额，闲置额度不预先划走；正文缓存关闭或总额已满时，基础额度仍可复用。条数上限随预算增加，索引随实际条目和历史记录增长领取额度，淘汰后保留索引容量的记账；单条公开元数据仍最多 `256KiB`。`64MiB` 配置允许公开元数据最多 `16MiB`，其中扩充的最多 `15MiB` 包含在响应缓存总额内；热 `HEAD` 和 `OPTIONS` 无需读取文件。没有可复用的原始或目标编码正文时，仍取得来源保护，群集保留数据库读租约。状态 `response_cache.public_bytes` 为公开元数据实际领取的扩充额度，`public_limit_bytes` 为扩充上限，`metadata_bytes` 为正文索引已领取的额度，`entry_limit` 为条数上限；`public_read_cache` 提供条目、额度、命中、刷新失败和队列跳过计数，原始 `private`/`no-store` 元数据不准入。
- `write_flush_interval` 默认 `0s`，范围 `0s..60s`，控制文件同步和 S3 写缓存排空前的合并等待；后端积压超龄、缓存压力、显式 flush 和正常关闭提前推进，重启恢复不等待此间隔。
- `write_backlog_max_age` 默认 `5m`，范围 `1s..24h`，超过后优先处理旧来源，新的 S3 缓存写入遵守 `upload_cache_overflow` 的同步回退或 `503 SlowDown` 策略，本地缓冲写入改为等待持久化。年龄来自每秒更新的有界后端快照，刷新失败超过 5 秒时停止接收新的待排空积压；已有来源保留并重试，不按年龄删除。该期限是准入及调度阈值，不保证故障后端在期限内完成上传。
- `background_scheduling` 默认 `balanced`，可选 `foreground`。前台优先在每个节点上将后台对每个后端读、写和控制并发的占用限制为一半（向下取整且至少一个），有等待时为后台保留一个位置；单槽沿用老化调度。群集共享配额、CPU、进程总 I/O 和数据库预算仍共同约束，配置变化不取消在途工作。
  节点将暂存文件转成区块时，`balanced` 会沿用领取任务时取得的上传名额。`foreground` 在转换前归还名额，优先处理已在等待的前台上传。
- `write_processing` 默认 `inline`，开启 CDC 或 raw 去重时可选 `background`。后台 CDC 的普通 PUT 先保存可读 raw，再分块、查重和编码，新块直接生成最终区块或区块包；Multipart 继续按到达数据流式分块。S3 开启写缓存时确认本地文件与对象映射后响应，后台直接从缓存转换，不先上传完整 raw；没有写缓存时先等待完整原始文件可靠保存。本地 storage 不使用磁盘写缓存。raw 的 inline 去重先查重再上传，background 先保存独立文件再查重；已有工作保留接受时的设置和密钥，重启继续，切换表示保留对象元数据并等待已有读者释放保护；
- `cdc_enabled` 默认 true；local 和 S3 均可关闭。关闭时必须清除 block key，同时禁用压缩、pack 和 pack Range；Web 在草稿中联动这些值，保存后生效，重新开启不会恢复旧 key。已有对象保持可读；

- 连接超时、请求超时、重试次数、重试窗口、优先级老化、最低存储期限、未引用宽限和删除保留期；
- `multipart_idle_timeout` 指定未完成上传的空闲期限，默认 `24h`，可设为 `7d`。只有实际写入进展才会续期。完成请求中断后，清理任务会在空闲期限和相关租约都到期时释放分片及预留额度。
- local 的 `min_free_space`：目标后端文件系统的最低可用空间，默认 `1GiB`；S3 不提供此项；
- cache 开关、大小和条目由 S3 的 chunks/raw 磁盘读缓存共用。S3 raw 可启用 `upload_cache`，文件同步到节点缓存、对象映射提交后响应，随后去重及上传；群集使用同样的节点本地缓存合同，跨节点未就绪读取短等后返回可重试错误。本地 storage 不使用磁盘读写缓存。实例待上传总额与后端局部限额同时生效。`upload_cache_overflow` 默认 `fallback`，缓存不可用时回退同步处理；设为 `reject` 则返回 `503 SlowDown`，请客户端稍后重试。关闭缓存时该选项不生效，关闭缓存或缩小额度不会丢弃既有待上传唯一副本；
- compression 的 `never`、`always`、`sample`、等级、采样等级和最小节省阈值；
- 开启 CDC 的本地和 S3 后端默认组包。每个后端可单独设置 `pack_enabled`、包大小和刷新、回收、合包及 Range 读取策略。关闭组包后，已有区块包仍可读取。
- `pack_concurrency`、`integrity_concurrency`、`integrity_rps`、`integrity_bandwidth`、`integrity_batch_timeout`；
- storage 级 read/upload/control、pack、integrity、maintenance、migration 并发和字节预算。

后端策略在 Web storage 页面及 `storage profile` CLI 中独立调整。并发、速率和字节预算保存后下一批任务使用新值；调大压缩工作区或 pack 大小若超出节点已分配的内存容量，会标记需要重启并暂停数据服务，重启后重新计算节点预算。预算本身不足的配置会被拒绝。单容器使用进程内并发队列和巡检速率账户，群集通过 PostgreSQL 共享这些额度。巡检同时检查 RPS 与字节预算，任一不足时均不扣减；大于一秒带宽预算的单批仍可前进。修改 profile 保留已消耗额度；单容器重启或重新启用 storage 后允许一次有界突发。

在单主控部署中，data 或 node 的待上传缓存用到节点限额的四分之三时，后台会在前台仍有请求时继续排空。节点有空闲 HTTP 内存时，可以从中预留一个写入槽所需的内存供后台使用。在同样的缓存压力下，如果常规写入名额已经用完，数据节点还可以用空闲内存接入一个有签名、长度已知且不超过 1 MiB 的普通 PUT，避免小文件长时间等大文件写完。

CDC 上传同步回退时，如果请求长度已知、正文放得进一个写入槽且 HTTP 内存充足，节点会先收齐正文，再分块、校验和写入后端。其余请求继续流式处理。两条回退路径都在后端写入并发布成功后响应。

### 读写预设

Web 存储编辑中的“读写策略”提供三套服务端模板，先预览差异与确认点，再载入当前草稿，点击保存后才生效。预设只组合当前后端的选项，不保存独立模式；选项不再完全匹配时显示自定义。CDC、去重、压缩、加密、pack、容量及其他后端不随预设改变。

| 选项 | `reliable` 可靠性优先 | `cached` 缓存优先 | `throughput` 吞吐优先 |
| --- | --- | --- | --- |
| 公共权限快照 | 每次确认 | 后台刷新，最长 5s | 后台刷新，最长 30s |
| 来源健康快照 | 每次确认 | 每次确认 | 后台刷新，最长 30s |
| 额外摘要 | 请求内复核 | 请求内复核 | 有界后台复核 |
| 单容器持久性 | durable | durable | local 为 buffered，S3 写缓存为 volatile |
| 写入处理 / 合并等待 | inline / 0s | inline / 0s | background / 1s |
| 后台调度 | balanced | foreground | foreground |

三套模板的公共快照刷新间隔均为 1s，积压期限均为 300s。S3 开启上传缓存且满额时使用 fallback，本地后端的 `upload_cache` 始终关闭。群集模板不包含 `write_durability`，节点本地写缓存仍需持久化。吞吐优先允许权限撤销延迟、未复核内容及崩溃丢失。普通单容器的 volatile 需要实例显式配置写入内存，预算为零时回退文件路径。

预览显示实际 SQLite 同步模式和单容器内存额度，但不会修改它们。选择可靠性优先不会自动把 SQLite NORMAL/OFF 改回 FULL，也不会更改进程关闭等待。群集各数据节点的实际内存额度在节点运行配置查看。CLI 的预览和保存步骤见[CLI 参考](cli-reference.md#存储)。

上传空闲期限和 local 后端的磁盘余量由各后端独立保存，重启或修改节点参数不会覆盖这些值。`instance.min_free_space` 继续保护节点数据目录中的 Multipart 暂存和缓存；同一文件系统上的并发写入共享预留账户，目标后端另按自己的余量限制检查。

## 加密、压缩与存量维护

block key 在数据库生成，创建后算法和材料不可更改。支持 AES-256-GCM、ChaCha20-Poly1305 和无加密，默认 AES-256-GCM；storage 只绑定已有 block key，未找到匹配算法的 key 时表单提供“在新标签页创建 key”的入口，不会在保存 storage 时隐式生成。

切换 storage 当前 key、压缩规则或区块包策略只影响新写入。`storage rewrite` 是显式、可预览、可确认、可暂停、可重试的低优先级任务，按 encoding/pack fingerprint 重写需要转换的存量来源；保存表单和“载入预设”都不会自动启动 rewrite。旧 key 在所有物理来源和任务释放后才可删除。单容器 rewrite 只创建一个任务，保存扫描上界和游标，按区块 ID 顺序推进；群集保留分片子任务。

## 模式与 CLI

入口命令决定角色，配置文件按上述角色要求提供：

```sh
mokyu                 # 单容器模式
mokyu control         # 多控制节点群集的主控
mokyu relay           # 地区中继
mokyu worker          # worker
mokyu data            # data
mokyu cli status      # 本机管理端口
```

`mokyu cli` 连接本机 `127.0.0.1`，端口取自 `instance.listen_mgmt`，默认为 9002。单容器和单主控的主容器使用部署密钥认证，多控制节点群集的主控使用本机 `node.json` 凭据。地区中继和其他远端节点的本机 CLI 提供 `status`。节点建立有效会话并完成配置同步后才启动数据入口或任务调度。连接、恢复、隔离或排空期间也可以查询本机状态。部署模式由单容器或主控的 `cluster mode single|single_control|cluster` 管理，成功切换后重启相应进程。

图片处理属于桶设置，不依赖实例 TOML 开关。设置位置、默认输入上限、媒体库预览和独立的处理预算见[图片处理](image-processing.md)。

## 运行环境信息

运行配置沿用现有字段列表，以“运行环境 / 读取值”展示数据库程序、连接初始化时的版本和结构版本，以及程序版本、平台、CPU 和内存识别结果。环境行只读；`effective.*` 仍是高级详情中的最终预算。MySQL 配置连接 MariaDB 时，程序名称显示 MariaDB。

CPU 配额保留小数；启动时可用内存不代表当前剩余内存，也不等于容器上限。未限制、无法读取、尚未读取和不适用分别展示，零值仍是有效数值。从库版本只在按需连接成功后保存，浏览页面不会触发从库连接；读取时间不代表实时健康状态。密码、密码文件和部署密钥不回显，从库继承的非秘密配置标注为继承值。

群集的运行配置分为“部署设置”和“节点信息”。部署设置展示主库保存的目标值及相关节点的生效进度；节点信息固定选择 node id，展示实际加载的配置、修订、环境和有效预算，字段只读。当前接入的控制节点与选中的查看目标分别标明。单容器继续使用原页面结构，不显示群集范围切换或节点选择。

### CORS 共享缓存

运行设置 `requests.cors_cache_size` 默认 `1MiB`，是每节点策略、桶关联、排队任务及在途引用的总记账上限，不预分配策略空间，队列和控制结构计入最多 `16KiB` 固定记账，其余内存随策略和桶关联增长，不超过实例内存预算的 1/16。`requests.cors_cache_entries` 默认 `256`，按不同策略内容计数；内存上限至少 `32KiB`，策略数范围为 `1..1000000`。群集共享配置目标，每节点独立缓存，保存后重启节点生效。

相同规则共享原始 JSON、解析结果和固定响应头，公共对象快照也引用该策略。空闲不会使策略自动删除；达到上限时先淘汰最近访问最早的策略及其桶关联，任一关联桶的访问都会刷新策略热度。没有其他策略可回收时，再淘汰冷桶关联，保留唯一共享策略；仍无空间则按正常查询结果响应并跳过缓存。

未命中时复用当前查询中的规则，本次 CORS 匹配完成后直接响应；共享登记、回填及更新确认由有界后台队列执行，队列满不等待。启用 CORS 后台缓存允许旧规则保留到最大有效期，本节点设置修改立即失效；确认失败不能延长有效期，到期使用正常查询结果。该开关不放宽对象权限或签名校验。状态中的 `cors_cache.entries` 为策略数，`buckets` 为关联数，`pending` 为待处理桶数，`live_bytes` 包括已淘汰但仍被请求引用的内存。
