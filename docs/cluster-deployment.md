# 群集部署

Mokyu 可部署一个主容器，或在 PostgreSQL 上部署多个平等的 control。data 提供 S3 和公共读，worker 处理共享后台任务，node 兼任两者。远端节点读取签名的 control 宣告，在经过双向认证的节点连接上取得元数据和任务，再直接读写后端存储。需要跨地区接入时，可在节点附近部署地区中继（relay），由它把控制请求转交给主控。只有主控连接元数据库并持有部署密钥。

## 单主控群集

没有桶、对象或 local/S3 后端的空部署，可以保持维护状态进入群集模式，先完成 [storage 登记与群集配置](storage-clusters.md)。启用原生后端并通过写入和读回检查后即可退出维护。

`single_control` 的英文名称是 **Single Control Cluster**。一个主容器运行 `mokyu`，负责管理、S3、公共读和元数据。PostgreSQL、MySQL、MariaDB 或 SQLite 均可作为元数据库，由主容器以独占运行权访问。远端 data、worker 和 node 通过 `control_url` 发现控制面，随后连接宣告的节点端口。数据存储可使用 S3 或 Mokyu 存储群集。

| 已接入的远端角色 | 接受数据流量 | 处理共享后台任务 |
| --- | --- | --- |
| 零节点 | 主容器 | 主容器 |
| data | 主容器、data | 主容器 |
| 就绪的 worker | 主容器 | worker |
| 就绪的 node | 主容器、node | node |
| data 与就绪的 worker | 主容器、data | worker |

登记的 worker 或 node 首次就绪后接管共享任务。接管后所有远端 worker 临时离线，任务会排队等待。最后一个具备 worker 能力的远端身份被安全释放后，主容器重新领取共享任务。依赖 `pending/` 中唯一文件的工作始终由持有文件的节点处理。客户端可将 S3 和公共读流量直接发给选定的 data 或 node。

### 切入与回切

1. 将本地正式存储上的对象迁到可用的共享后端。移除所有 local 后端定义，包括已停用的定义。排空活动读写、分片和未完成任务。切换后，新建 Multipart 会话按 [Multipart 暂存策略](configuration.md#multipart-暂存)保留尾块，需要转存时写入该会话创建时绑定的桶后端。
2. 在主容器通过本机 CLI 执行 `mokyu cli maintenance enable` 和 `mokyu cli cluster mode single_control`。随后重启同一个 `mokyu` 主容器，保留数据库、持久目录和部署密钥。用 `mokyu cli status` 核对模式和修订，再执行 `mokyu cli maintenance disable`。
3. 通过本机 CLI 执行 `mokyu cli cluster create worker-1 worker`，将输出仅保存到该节点的 `node.json`。配置 `instance.control_url` 后启动 `mokyu worker`。接入 data 或 node 时，以对应角色创建身份，并配置 `instance.listen_node` 和 `instance.node_url`，让其他节点能直接连接它。Web 服务页可查看主容器职责、远端登记数、就绪能力和最近报告。`cluster status`、`cluster nodes` 提供相同部署的命令行视图。
4. 退役节点时先转移流量并排空唯一文件、写入及受保护读取，停止节点，执行 `mokyu cli cluster release worker-1 --confirm`。离线时若仍有唯一副本，恢复原身份和目录以完成排空。回切时先释放全部远端，开启维护，执行 `mokyu cli cluster mode single`，重启主容器，退出维护并读回已有对象。

PostgreSQL 还支持多控制节点的 `cluster`。两种群集之间切换时，先安全退役不再使用的远端身份与额外 control，停掉会持有控制权的其他进程，根据目标模式选用 `mokyu` 或 `mokyu control` 启动。部署模式只通过本机 CLI 切换。

## 拓扑与配置

```text
节点发现    data / worker / node / storage -> control.example.com -> control:9002
运行 RPC    data / worker / node / storage -> control:9003
地区中继    data / worker / node / storage -> relay:9003 -> control:9003
节点传输    data / node <-> data / node / storage:9003（node_url）
后端读写    获准的数据节点 -> 桶配置的 S3 后端
元数据      control-a / control-b -> PostgreSQL

S3 clients -> s3.example.com      -> data / node:9000
Public GET -> media.example.com   -> data / node:9001
Management -> control.example.com -> control:9002
```

| 角色 | 启动配置 | 入口和职责 |
| --- | --- | --- |
| `mokyu control` | database、deployment_key、唯一 instance.name，可选 replica_database | 管理端口提供管理页面、管理 API、CLI 与只读节点宣告；节点端口提供运行 RPC；处理数据库任务、授权、调度与租约 |
| `mokyu relay` | control_url、地区中继的 node.json、本机监听和宣告地址 | 接收同地区节点的控制请求，转交给能访问数据库的 control。管理端口提供本机状态和初始地址清单 |
| `mokyu data` | control_url、本机预算和数据目录、预创建 node.json | 提供 S3/公共读、正文传输并执行依赖本机文件的后台工作；本机 status |
| `mokyu worker` | control_url、本机预算和数据目录、预创建 node.json | 执行来源已在共享后端就绪的后台工作；本机 status |
| `mokyu node` | control_url、本机预算和数据目录、预创建 node.json | node (data + worker)：同时提供 data 与 worker 的能力，共用一份身份、会话、目录与资源预算；本机 status |
| `mokyu storage` | control_url、storage_group、数据目录和预创建的 node.json | 向 control 宣告介质和容量，在节点端口按授权接收或读取物理分片 |

每个进程使用独立配置和持久 data 目录。control 使用 [`config.example.toml`](../config.example.toml)，data/worker/node/relay 使用 [`config.node.example.toml`](../config.node.example.toml)，storage 使用 [`config.storage.example.toml`](../config.storage.example.toml)。节点禁止配置 database、replica_database、deployment_key 和数据库连接预算；名称由预创建身份确定。数据库只需允许 control 访问。后端 S3 或原生 storage 应允许相应节点直接访问。

data、node、storage、relay 和各 control 通过 `instance.listen_node` 指定本机监听地址，通过 `instance.node_url` 宣告其他节点可以直接连接的地址。纯 worker 可仅发起出站连接。远端容器的本机状态与 CLI 默认监听 `127.0.0.1:9002`。

control 执行 usage、桶 purge 和历史清理等数据库任务。普通共享任务由 worker 或 node 执行；依赖 data/node 本机文件的上传、转换和处理任务只交给所属节点，断线或租约过期也不会转派。只有所需来源全部在共享后端就绪并确认后，后续工作才能作为共享任务领取；多个 control 通过持久任务租约协调。数据库高可用、主备切换及旧主库隔离由部署环境负责。

单主控群集的 data 或 node 发布本机暂存文件后会唤醒所属节点的上传队列。前台 S3 和公共读繁忙时，节点先交回已完成任务的结果，在流量空档继续领取。前台持续繁忙时，最多等 25 秒就会再次尝试领取，实际开始时间还取决于可用的存储名额和节点资源。当暂存文件已传到共享后端，后续任务转为可在其他节点执行时，主控也会唤醒可接手的调度器。

维护计划按配置变化、通知和已知到期时间重新计算；每秒核对轻量状态以补偿丢失提示。需要调度时仍通过数据库短锁协调，任务领取与执行继续使用原子操作和租约。

## 网络与多地址

`instance.control_url` 是首次发现 control 的 HTTP 或 HTTPS 地址，可以填写域名或 IP，并指定端口。公网部署可使用 `https://control.example.com`。如果多个 HTTPS 入口共用这个域名，可为它配置多个 A 记录，各入口提供该域名的有效证书并转发到相应的 control。

```text
control.example.com A <control-a-public-ip>
control.example.com A <control-b-public-ip>
```

首次发现时，节点验证宣告的部署、签名、修订和有效期，随后通过清单中的地址直接连接相应节点。后续地址变更和续签都通过这个连接传递。为接受连接的节点开放 TCP 9003，或开放配置的节点端口。

S3/公共读域名也可以有多个 data/node 地址；这是面向 S3 客户端的入口选择，客户端需处理不可用节点并遵守重试规则。

### Nginx 与 Cloudflare

Nginx 可为管理、S3、公共读取以及只读宣告终止 TLS。示例使用 HTTP/2 回源，并保留原始 Host、URI 和查询串。[Nginx 示例](../nginx.example.conf)

管理和发现域名可以经 CDN 接入。节点宣告的 TCP 地址必须直接到达相应容器，可用单独的 DNS 记录或 IP。

### 部署地区中继

地区中继会把本地节点的控制请求转交给主控。建议选用能稳定连接至少一台主控的服务器，部署前在业务高峰检查它到主控 `node_url` 的延迟、丢包和可用带宽。

例如，主控和数据库都在日本，香港的 data 和 worker 可以通过香港地区中继连接日本主控。在主控为中继签发身份，将生成的 `node.json` 保存到中继的数据目录。

```sh
umask 077
mkdir hk-1
docker exec mokyu-control mokyu cli cluster create hk-1 relay > hk-1/node.json
```

将 `hk-1` 挂载为中继容器的 `/data`，确保容器用户可读写该目录。配置日本主控的发现地址和香港中继自己的节点地址，再运行 `mokyu relay`。

```toml
[instance]
control_url = "https://control.jp.example"
region = "hk"
node_url = "tcp://relay.hk.example:9003"

# Listeners
listen_mgmt = "127.0.0.1:9002"
listen_node = "0.0.0.0:9003"
```

将香港节点的 `instance.region` 也设为 `hk`。日本主控验证原节点的身份，办理续租和事务提交。对象正文沿 data、storage 和存储后端之间的连接传输。单主控模式可以增加多个地区中继，数据库仍由原主容器独占。主控和地区中继的连接状态可在「群集状态」的节点详情中查看。

## 安装与启动

1. 准备 PostgreSQL、单容器/control 的配置和固定部署密钥，先按[部署与恢复](deployment-and-recovery.md)完成管理员初始化，配置共享后端（S3 或 Mokyu 存储群集）及存储桶。群集禁止 local 后端，Multipart 尾块按创建上传时的桶后端转存。
2. 在单容器上进入维护模式并排空工作，执行 `mokyu cli cluster mode cluster`，随后停止该进程。使用有唯一名称的配置启动 `mokyu control`；其他 control 使用同一数据库和部署密钥、各自的名称与目录。
3. 配置管理域名的 HTTPS 代理和节点间可达的 TCP 9003，在 control 为每个远端节点签发身份。创建或强制重发时，直接将输出保存到该节点的私有数据目录。

   ```sh
   umask 077
   mkdir -p data-1 worker-1 node-1
   docker exec mokyu-control mokyu cli cluster create data-1 data > data-1/node.json
   docker exec mokyu-control mokyu cli cluster create worker-1 worker > worker-1/node.json
   docker exec mokyu-control mokyu cli cluster create node-1 node > node-1/node.json
   ```

4. 为每个节点准备独立目录和 `config.node.example.toml`，设置 control_url，安全传送对应 node.json，并给运行用户读写权限。官方镜像使用 UID/GID 10001，身份文件权限为 0600。用与身份一致的命令启动，例如 `mokyu worker` 或 `mokyu relay`。
5. 通过本机 `mokyu cli status` 和管理面检查会话、配置与节点状态，退出维护模式后检查 `status --ready`。data/node 完成同步后提供 S3/公共读；worker/node 领取共享工作，data/node 同时推进本机工作。

未指定角色的 `mokyu` 用于单容器和单主控群集。data、worker、node、storage 和 relay 的本机 CLI 提供 `status`；其他管理命令在单容器/control 执行。

## 节点身份与恢复

多主控部署在首次启动时通过 PostgreSQL 登记各主控，之后用各自的 `node.json` 恢复。data、worker、node、storage 和 relay 使用预签发的身份读取 9002 的签名宣告，再经 9003 登记运行会话。缺少身份文件或角色不符会拒绝启动。连接中断时可查询本机状态，同一身份的两个活跃进程会产生所有权冲突。

把每个节点的 node.json 和 pending 目录纳入与数据库一致的备份；cache 可丢弃，无需备份。重建时恢复对应身份和 pending 文件并确保原进程已停止，目录布局见[存储格式](storage-format.md#本地目录和缓存)。远端节点身份文件不可恢复时，在 control 执行 `cluster rotate NAME --confirm`，安全保存返回文件并替换后重启；该操作保留节点 UUID、递增凭据代次、隔离旧会话并撤销旧任务租约。它不能恢复已经丢失的本机唯一正文。control 文件丢失时先恢复备份；无法恢复则释放原 control 身份后重新注册。

| 命令 | 行为 |
| --- | --- |
| `cluster status` | 部署模式和修订、远端登记数、就绪能力、共享任务归属和 local 存储数 |
| `cluster nodes` | 节点身份、角色、启用状态及最近报告 |
| `cluster handoff UUID` | 查看准备进度、修订和仍依赖该节点的工作 |
| `cluster handoff UUID prepare --revision N` | 停止接收新请求，交接本机唯一数据并等现有工作结束 |
| `cluster handoff UUID cancel --revision N` | 取消准备。存储节点停止在途自动搬运，已切换的分片留在目标盘 |
| `cluster handoff UUID resume --revision N` | 恢复已交接的节点，上线核对后重新接单 |
| `cluster create NAME data/worker/node/storage/relay` | 为远端节点签发长期 node.json |
| `cluster rekey UUID --generation N` | 通过已认证的连接轮换密钥，并在节点本机更新 node.json |
| `cluster rotate NAME --confirm` | 强制重发远端节点身份，返回需要重新交付的 node.json |
| `cluster release NAME --confirm` | 检查节点本机唯一文件和保护，安全释放后重新调度共享工作 |

启用后端写缓存时，确认规则取决于 storage 的持久性档位；待上传唯一文件保留在所属节点。其他节点可通过持有者的节点直连地址读取所需范围。持有者不可达且桶后端暂无该版本时，正文请求返回 `503 SlowDown` 和 `Retry-After: 60`。HEAD、列表和命中 ETag 的条件请求可直接使用元数据。释放或轮换前应在 control 完成 `cache flush`，不能把释放节点当成迁移本机文件。正常 SIGTERM 停止新准入并继续续租、任务结果确认和本机上传排空；超过退出期限会报告未完成项，后续依赖原目录恢复。

临时停止 data、worker 或 node 时，在群集面板的节点详情选择「准备下线」，或从 control 运行上述命令。修订取自刚查询到的状态。只有显示「可安全下线」时才停止容器；重启会保留停接状态，直至恢复服务。离线或后端不可用时，未完成的交接继续等待。准备下线不会删除身份，也不会替你调整外部负载均衡。

## 模式切换和恢复

在主容器或最后一个 control 上运行 `cluster mode MODE`。PostgreSQL 支持 `single`、`single_control` 和 `cluster`。MySQL、MariaDB 和 SQLite 支持前两项。切换前先进入维护并排空工作。

1. 暂停定时维护，完成或中止上传与任务，使用 `cache flush` 排空唯一暂存。进入群集前迁移并移除 local 存储，检查各桶后端可写。回到单容器前释放其他启用节点。
2. 停止其他进程，包括已释放但仍运行的进程；只保留执行切换的单容器/control。执行 `maintenance enable`，等待活动读写、读取租约和后台工作排空。
3. 执行模式切换。服务在数据库独占运行权下更新部署模式，当前进程进入需要重启的状态；停止它，再按目标模式启动。
4. 核对状态和配置，执行 `maintenance disable`，恢复维护计划并检查 `status --ready`。

重复设置相同模式不重复切换。未完成 Multipart、唯一来源或任务会阻止切换；失败任务历史保留，不自动转换任务树。请求中断或结果未知时先查询部署模式再重启。节点收到模式、凭据或运行权失效后停止相应工作；配置同步和续租分别以 control 的业务回执为准。

## 存储限制与迁移

群集模式禁用 local 存储。单容器模式切换到群集模式时，Mokyu 会检查存储和运行状态，不会替部署管理员上传文件：

1. 选择迁移方式：新建 S3 storage 和目标桶，由 Web/CLI 的对象复制或移动任务迁移；或在单容器维护状态下，自行完整搬运原存储命名空间和根 `mokyu.json` 到 S3，再修改原 storage 的类型与连接参数。具体边界见[存储格式](storage-format.md#原始文件)。
2. 自行搬迁前完成或中止 Multipart、排空待写来源及后台任务，停用公共/S3 入口和后台清理，复制后核对完整性；修改类型后重启单容器。由 Mokyu 跨存储迁移时核对任务结果，再移除原 local 桶和 storage。桶的 storage 绑定不直接更改。
3. 迁移并移除 local 存储，确认桶绑定的共享后端可用，再用 `cluster mode single_control` 或 `cluster mode cluster` 切入目标模式。

桶绑定的 `storage_id` 永久不变；同一 storage 的桶共享去重，不跨 storage 去重。跨 storage 的对象迁移由 Mokyu 异步任务负责复制、权限、校验和发布一致性；部署管理员负责目标容量、凭据、网络和供应商策略。

## 可选 PostgreSQL 从库

只在 control 配置 `[replica_database]`，字段和最小只读权限见[配置参考](configuration.md#replica_database)。从库仅用于合格匿名公共读的后续区块映射页；首个 OpenRead、当前对象、权限、Range 起点、物理来源、租约和写入仍在主库处理。签名读取和后台任务不使用从库。

control 检查从库的部署身份、结构版本、hot standby 状态，以及同一快照中的读标记和载荷修订。池忙、未追平、身份异常或查询超时均沿当前窗口回退主库，不增加节点 RPC。连接获取最多 200ms，分页查询最多 100ms；不等待 WAL 追平、不重播已发字节、不拼接对象版本。

control 主库池至少五个连接，另有池外运行权连接；从库预算独立，不能代替主库可靠写与回退容量。`status.read_replica` 提供状态、尝试、成功页、未追平、错误、忙碌和回退计数；每页仍重新检查可见性。主库故障转移和旧主隔离由部署环境处理，从库不能让节点脱离 control 独立授权。

## 备份与故障边界

重启后，未完成的 Multipart 保留原上传 ID。其他节点使用 control 签发的范围许可从持有节点读取本地数据。超时转存和主动下线均使用该上传绑定的桶后端，后端可以是 S3 或原生存储群集。持有节点暂时断线时，依赖本机唯一来源的操作提示稍后重试；确认介质丢失时可重传对应 Part。 准备下线期间可以取消交接。已提交的后端位置继续有效；只为这次下线启动的尾块传输停止，迟到的回执无法切换位置。

备份所用元数据库及其恢复日志、部署密钥、各节点持久目录及后端载荷，参见[部署与恢复](deployment-and-recovery.md)。元数据和正文必须属于一致的恢复边界，单独的对象存储副本不能恢复数据库、权限或密钥。

读取在 control 上固定对象版本和精确物理来源，NodeSession 批量续租和释放；丢失释放由 TTL 回收，超时租约不能复活。control 失联后只在已确认运行权及来源保护期限内继续已有工作，不能无限发布或读取。断线恢复重新同步权威配置、资源和任务；连接切换不直接等于业务失败或成功。

对象、权限、桶路由和存储策略的变化随业务事务保存通知及目标会话代次。多 control 通过 PostgreSQL 唤醒，单主控使用本机唤醒。两种模式都从持久记录恢复未确认的投递，并向当前会话发送失效批次。节点先隔离旧授权，再确认应用，并主动刷新仍驻留的元数据；正文不随通知传输。control 退出或确认丢失可重投，旧代次退役不等于已收到通知。通知不能代替公开快照硬期限、来源检查或读取保护。

已初始化节点在一次 OpenRead 中取得首窗口的对象映射、缺失的存储与解密材料、相交的 raw 页摘要及本次获授的读取名额，随后直接访问后端存储。`include` 选择所需材料，`cached` 声明仍持有的修订。超出消息预算时，ReadWindow 取得后续窗口；多个区块和 raw 段在现有名额内并发。控制节点切换或重试继续核对读取身份、来源版本和期限。[节点 RPC](node-rpc.md)

## 节点观测

群集的节点报告独立于心跳和请求执行，每约十秒保存一次本地资源、缓存、请求和队列快照。页面查询数据库中的报告，不逐台连接节点。联系状态（在线、失联、尚未报告、已释放）、工作状态、报告新鲜度和配置状态分别显示；最近心跳或报告超过三十秒即不作为当前生效证明。没有注册身份的失败容器只能通过本机状态和日志诊断。

节点报告绑定有效注册凭据、启动编号及递增序号，旧启动、乱序和已释放身份不能覆盖新报告。配置只包含实际加载的白名单值及修订，秘密在持久化前脱敏；静态配置与动态状态各有大小上限。报告失败保留旧时间，不影响心跳。节点详情最多返回二十项正在执行的任务。

部署共享设置保存后，按角色实际使用的字段比较每个节点的加载值。值不同表示需要重启；值相同但修订不同表示值一致，不强制重启；报告缺失、过期或格式未知表示状态未知。Web 设置只对 control 生效，S3 域名和区域只对 data 生效；control 的 Web 上传仍使用上传超时和并发限制。这里不提供跨节点修改配置文件、自动重启或自动释放节点。

管理控制台的群集服务状态默认显示概况和节点列表，可按名称、角色、联系或工作状态筛选。默认排除已释放节点，可单独筛选查看；详情按固定 node id 展示最近报告、缓存/队列和当前任务。节点未响应与工作受限分别呈现，没有独立 worker 不被视为故障。部署配置提示使用全体相关节点的报告，不以接入 control 的修订代替群集生效情况。

节点历史按 `metrics.runtime_interval` 记录，保留期沿用 `metrics.runtime_retention`。运行指标的预期节点包括已启用的 control、data、worker 和 node，每个节点只计一次。漏报或离线的节点仍计入预期数。storage 的在线成员数在存储群集页单独显示。

control 平等竞争短期汇总锁，每轮最多读取 4096 个有联系的上报节点的最近两个采样。超过范围的节点仍计入预期数，并显示部分覆盖。汇总和清理受超时限制，清理每轮最多八批，每批最多一千项。失败时保留已有结果，页面请求直接读取已保存的历史。

请求和后端流量先按相同节点、启动编号与单调时间计算差分，再相加；公共请求统计只计 Web/S3 数据入口，不计 control 管理流量。缓存命中率使用有效窗口的命中数之和除以查询数之和，不平均各节点百分比。不汇总节点 p95/p99。重启后的首样本和缺失基线显示未知；共享待上传和任务只从主库统计一次。各节点缓存及 RSS 为有覆盖说明的副本总和，不等于部署唯一文件量。

节点详情显示发现地址、当前会话所在的 control、选址原因和 RPC 延迟。展开「控制请求去向」可核对各 control 的地区、尝试次数，以及最近一次读取和发布对象时使用的节点。地区相同的多个 control 可以分担节点会话。最近错误保留为诊断记录，不能仅凭该字段判断当前离线；当前工作以会话阶段和报告时间为准。未采样队列显示未知，不伪造零值。访问观测使用独立有界批次，缺报或丢批会重置统计覆盖起点，不阻塞前台读取。
