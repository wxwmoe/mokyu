# 管理页面与 API

管理端口默认 `9002`。页面使用同源 `/api/v1/`，接口与 CLI 复用授权、发布和维护服务。日常使用见[管理指南](management.md)；请求与响应类型以 `GET /api/v1/openapi.json` 为准，亦可运行 `mokyu tool openapi` 离线导出。`GET /api/v1/info` 返回产品、程序版本和契约标识。

## 通用约定

- 认证使用 `mokyu_session` Cookie 或 `Authorization: Bearer TOKEN`，不能混用，令牌不能放入 URL。Cookie 为 HttpOnly、SameSite=Strict，Secure 和固定寿命见[配置](configuration.md#runtime-设置)。
- Cookie 写请求要求 `Origin` 精确匹配 `web.origin`，并提交 `X-CSRF-Token`；登录、安装引导要求 Origin。`GET /api/v1/auth/session` 返回 CSRF token。Bearer 不使用 CSRF，桶 CORS 不作用于管理接口。
- 登录、首次安装状态、安装提交、info 和 OpenAPI 无需已有会话，其余入口默认拒绝未认证请求。账户与 Token 自助管理仅接受 Cookie；管理员明确签发的 system Token 可调用实例管理入口。
- 部分敏感管理写操作要求最近五分钟内验证过密码。收到 `403 ReauthenticationRequired` 时，管理页面会弹窗输入当前密码。API 客户端应在 `POST /api/v1/account/reauth` 成功后重试原请求。自动续期只延长会话。system Token 使用自身凭据调用允许的管理入口。
- JSON 默认上限 16 KiB；桶设置 128 KiB、授权与密钥 512 KiB、对象批量操作和上传完成 2 MiB。UploadPart 按预期分片大小校验。
- key 按原始 UTF-8 传递，不折叠斜杠、空格或路径段。身份使用不透明字符串，可能是 UUID 或十进制整数，客户端不得作数值转换；字节量及新接口计数使用十进制字符串。游标不可解析或跨筛选范围复用；分页不保证跨请求快照。
- 私有响应为 `Cache-Control: private, no-store`。GET 支持 HEAD，HEAD 无正文。错误为 `{error,code,request_id}`，与 `X-Request-ID` 对应；不回显密码、SQL 或请求正文。

| HTTP 状态 | 含义 |
| --- | --- |
| 400 / 422 | 无效参数、查询或 JSON |
| 403 | 身份、Origin、CSRF、权限或配额限制 |
| 404 | 资源不存在或不可见 |
| 409 | 状态冲突、维护前提不满足、幂等编号冲突 |
| 412 | 对象版本或设置修订号已变化 |
| 413 | 请求体超限 |
| 503 / 504 / 500 | 繁忙或索引未就绪 / 超时 / 内部失败 |

## 会话

`GET /api/v1/system/status` 保留本机状态语义，另返回持久模式 `deployment_mode`、修订 `deployment_mode_revision`、启动模式和修订 `started_mode`、`started_mode_revision`、数据库支持的 `supported_modes`。仅群集包含 `current_node`（可空的注册 id、配置名称及角色）；单容器为 null。`GET /api/v1/system/config` 的环境行使用 `origin=environment`、`value_mode=read`，只读且不要求重启；缺失值以 `value_state=unavailable/not_read/not_applicable/unlimited` 区分，`value` 为空。数值零不属于缺失值。从库继承的非秘密配置使用 `value_mode=inherited`；环境观察不触发实时数据库探测。

| 方法与路径 | 用途 |
| --- | --- |
| `POST /api/v1/auth/login`、`POST /api/v1/auth/logout` | 登录、撤销当前会话 |
| `POST /api/v1/auth/refresh` | 使用请求体中的 refresh token 续期当前会话并轮换必要的凭据 |
| `GET /api/v1/auth/session`、`GET /api/v1/account` | 身份、个人资料及能力 |
| `PUT /api/v1/account` | 保存显示名、语言、主题及头像偏好 |
| `POST /api/v1/account/password` | 原密码验证后改密，保留当前会话、撤销其余会话及已有个人 Token |
| `POST /api/v1/account/reauth` | 验证密码，为敏感操作建立五分钟窗口 |
| `GET /api/v1/account/sessions` | 最多 100 个有效会话及 `more`，不返回认证凭据 |
| `DELETE /api/v1/account/sessions/{id}`、`DELETE /api/v1/account/sessions` | 撤销指定会话 / 其余会话 |
| `GET /api/v1/auth/bootstrap`、`POST /api/v1/auth/setup` | 首个管理员初始化 |

`locale` 为 en/zh-CN/ja/null，`theme` 为 auto/light/dark/null。null 使用浏览器偏好。显示名最多 240 UTF-8 字节，头像邮箱最多 320 字节；头像默认关闭，启用时用规范化邮箱的 SHA-256 构造 Gravatar URL。

密码为 12～1024 UTF-8 字节，哈希与验证共用两个并行名额。密码验证和会话创建同步检查用户版本，不能用重置前的验证结果创建新会话。`last_seen_at` 最多五分钟更新一次。登录响应和 refresh 响应返回一次性 refresh token；浏览器只在认证管理器调用 refresh 时从本地存储读取并放入 `{refresh_token}`，普通请求不会携带它。服务端只保存 refresh token 的哈希，并在轮换时撤销旧值。刷新失败不会恢复被撤销、禁用或已过期的身份。

首次安装仅在没有用户时开放。使用 `mokyu cli setup token` 生成一次性 token；数据库只保存哈希和一小时有效期，`POST /api/v1/auth/setup` 接收 `{token,username,password}`，成功后立即失效。CLI 创建首个管理员也会关闭初始化入口。

## 项目与权限

默认项目管理关闭，内置 Default 项目承载全部桶。管理员始终访问全实例；成员按项目角色和范围授权。创建额外项目或普通成员会开启项目管理；关闭前须移除额外项目、普通成员和成员关系。

| 角色 | 动作上限 |
| --- | --- |
| reader | `bucket.list`、`object.read`、`storage.inspect` |
| writer | reader + `object.write`、`object.delete`、`object.acl` |
| maintainer | writer + `bucket.settings` |

范围为 all 或 selected；selected 的逐桶 actions 与角色取交集。桶列表的 `actions` 是当前身份的有效能力。S3 与 Web 在写入发布前复核授权；撤权阻止旧请求发布，已获授权的读取正文可完成。匿名 public-read 与成员权限独立。

| 方法与路径 | 用途 |
| --- | --- |
| `GET/POST /api/v1/projects`、`PUT/DELETE /api/v1/projects/{id}` | 项目目录、创建、修改及删除空项目 |
| `GET/PUT /api/v1/runtime-settings/projects` | 项目管理开关 `{enabled}` |
| `GET /api/v1/projects/{id}/members` | 项目成员及授权 |
| `PUT/DELETE /api/v1/projects/{id}/members/{user}` | 完整替换 `{role,scope,grants,external_grants}` / 移除成员 |
| `GET/POST /api/v1/users`、`GET/PATCH/DELETE /api/v1/users/{id}` | 用户目录、创建、角色与状态、删除 |
| `POST /api/v1/users/{id}/reset-password` | 重置密码及下次改密要求 |

用户、项目及成员写操作限管理员。最后一个启用的管理员不可被删除、禁用或降级。角色/状态变更和重置密码撤销会话与旧 Token；删除用户不删除项目数据或 S3 应用密钥。`must_change_password` 只允许访问个人设置并完成改密。

用户目录支持 q/role/after/limit，每页最多 100；项目与成员列表最多 1000。成员授权最多 1000 个不同桶，all 的 grants 必须为空；项目名 1～128 字节，描述最多 2000 字节。

## 应用密钥与 API Token

| 方法与路径 | 用途 |
| --- | --- |
| `GET/POST /api/v1/s3-credentials` | 列举、创建项目 S3 应用密钥 |
| `PUT/DELETE /api/v1/s3-credentials/{key}` | 修改状态、有效期、授权 / 删除 |
| `PUT /api/v1/s3-credentials/{key}/grants` | 完整替换逐桶 actions |
| `POST /api/v1/s3-credentials/{key}/rotate` | 新密钥和可选旧密钥重叠期 |
| `GET/POST /api/v1/api-tokens`、`PUT/DELETE /api/v1/api-tokens/{id}` | 列举、创建、更新及撤销个人管理 Token |

S3 密钥由管理员管理，属于项目，只能授权同项目桶，创建者删除后仍有效。管理员使用有效会话即可创建、修改、轮换和撤销应用密钥。

个人 Token 权限与用户当前权限取交集，空 grants 没有桶权限。普通 Token 无全局任务、审计和用户管理权限。有效会话可以管理普通 Token 或按已有权限撤销 Token。创建或更新为 `system=true` 时，仅限管理员，须在最近五分钟内验证过密码，`grants` 和 `external_grants` 都须留空。system Token 允许全实例管理，Cookie 专属入口仍须使用 Web 会话。

secret 仅创建或轮换时返回。Token 只存哈希；S3 secret 由 deployment key 加密。label 1～128 字节，授权最多 1000 桶。`expires_in` 为正时长、最多 3650 天：密钥省略或 null 不到期；Token 省略为 90 天、null 不到期。更新的 `keep_expiry=true` 保留原时间；轮换 overlap 为 0～30 天。最近使用最多五分钟落库一次。S3 密钥使用时间在签名验证后进入有界后台队列，同一密钥合并回写；排队满、数据库超时或进程退出时允许丢弃本次统计，请求不等待此项回写。

## 外部存储桶

外部存储桶属于项目，连接普通 S3 对象空间。成员与 API Token 使用独立的 `external_grants`，每项仍为 `{bucket_id,actions}`，允许 `bucket.list`、`object.read`、`object.write`、`object.delete`、`object.acl`；正文写入与对象权限修改分别授权，权限与成员角色及当前用户权限取交集。内部桶的 grants 不授予外部桶权限。成员 `scope=all` 时两个 grants 列表都必须为空。

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/external-buckets` | 授权资源目录；可选 project/after/limit，默认 100、最多 200，返回 items/next |
| `POST /api/v1/external-buckets` | 创建 `{project_id,name,connection,access_key,secret_key}`，返回 201 |
| `GET/PATCH/DELETE /api/v1/external-buckets/{id}` | 查看、更新及删除；更新和删除须提交当前 revision |
| `POST /api/v1/external-buckets/{id}/test` | 提交 `{revision,node_id?}`，返回 202 和 `{task_id}` |
| `GET /api/v1/external-buckets/{id}/test` | 最新能力报告，无测试时为 null |
| `GET /api/v1/external-tests/{id}` | 按任务 ID 读取报告，连接删除后仍可查询 |
| `POST /api/v1/external-buckets/{id}/test/stop` | 提交 `{test_id}` 停止自动恢复，返回 204 |

connection 包含 `endpoint_url`、`region`、`bucket`、`prefix`（默认空）、`virtual_hosted`（默认 false）和 `allow_http`（默认 false）。endpoint 不接受用户名、密码、query 或 fragment；HTTP 需显式允许，HTTPS 验证证书。prefix 不带首尾斜线。更新采用 PATCH，省略的字段保留；凭据只接受写入，任何目录和报告都不返回凭据。修改成功递增 revision，修订冲突返回 409。

配置写入和能力测试限管理员，写操作需要最近认证。测试由 single 或群集 worker/node 执行，群集可指定 node_id；single 不接受 node_id。报告绑定启动时的连接修订，分别记录列举、读写、Range、条件操作、版本标识、Multipart、ACL 读取/修改及公共/私有访问能力；连接修改不改变已启动测试的目标。成功、权限不足、访问策略阻止、不支持、未执行、失败和结果未知分别展示，任务完成不表示所有能力都可用。

权限测试仅操作本任务的测试文件，核对正文、标记和版本后临时设为公共读，再恢复私有。公共读使用不带凭据的请求验证实际正文；私有访问检查匿名读取是否被拒绝。ACL 写入成功不代表桶策略允许对应访问效果，未知或无法解析的 ACL 不视为私有。测试结果只代表该连接修订下测试文件的访问情况。

测试只在 prefix 下随机的 `.mokyu-tests/<任务 UUID>/` 写入小对象，按已记录的对象版本和上传 ID 清理。未完成或仍需清理的测试阻止同一连接再次测试和删除；可通过后台任务接口暂停/恢复。停止自动恢复仅适用于 queued/paused/failed 且无有效节点分配的测试，会清除执行凭据并拒绝再次恢复，保留 `stopped=true`、原报告及待处理位置；不会把残留标成清理成功。

### 后端元数据日志

`GET /api/v1/storages/{name}/journal` 返回数据库记录的策略、修订、已发布序、开放段、最近确认时间与错误。管理员以 `PUT` 提交 `{revision,policy}`，修订不符返回 412。开放段按原策略封存后启用新策略，等待期间 `pending_policy` 为 true。`POST /api/v1/storages/{name}/journal/flush` 请求后台追平各桶在操作时的提交序。

S3 的 `mode` 可选 `put` 或 `multipart`。大小以字节表示，等待以秒表示。两种写法分别配置 `put_target_bytes`、`put_max_wait_seconds` 及 `part_target_bytes`、`part_max_wait_seconds`。Multipart 另有 `multipart_max_open_seconds`。等待值为 null 表示不限。日志段硬上限为 `segment_bytes`。桶选项和状态见下节。

本地后端的日志策略可只提交 `segment_bytes`、`snapshot_page_bytes` 和 `snapshot_trigger_bytes`。S3 的写入模式、聚合大小、分片大小与等待时间仅适用于远端发布。

通过 `POST /api/v1/storage-recoveries/probe` 提交来源连接可获取预览。用 `POST /api/v1/storage-recoveries/{id}/start` 指定桶、项目和恢复目标，`GET /api/v1/storage-recoveries/{id}` 返回进度。未封存的本地段按预览时已确认的字节边界读取。S3 独占接管可选择完成未关闭的日志 Multipart。

## 存储桶

`GET /api/v1/buckets/{bucket}/versions/retention-preview?days=30&keep=3` 需要桶设置和历史列表权限。只读统计至少已成为历史指定天数、且有足够多较新历史正文的版本。删除标记可确定旧正文成为历史的时间，但不会占用保留份数。若较新版本已永久删除，按仍可证明的下一版本时间计算。返回 `versions`、`logical_bytes`、`time_protected_bytes` 和 `shared_bytes`。时间恢复优先计入，后两项互不重复。按映射的逻辑长度统计共享载体，实际释放的磁盘空间受编码、包内其他区块和 GC 影响。

| 方法与路径 | 用途 |
| --- | --- |
| `GET/POST /api/v1/buckets` | 可见桶目录 / 创建桶；请求可含 `name`、`project_id`、`storage_id`，目录最多 1000 项 |
| `GET /api/v1/bucket-projects` | 当前用户可创建桶的项目及额度 |
| `GET/PUT /api/v1/buckets/{bucket}/settings` | 带 revision 的统一设置 |
| `GET /api/v1/buckets/{bucket}/cors`、`PUT /api/v1/buckets/{bucket}/cors` | 读取或替换 CORS 设置 |
| `GET /api/v1/buckets/{bucket}/website`、`PUT /api/v1/buckets/{bucket}/website` | 读取或替换网站设置 |
| `POST /api/v1/buckets/{bucket}/purge/preview` | 空桶删除或清桶的影响预览 |
| `DELETE /api/v1/buckets/{bucket}` | 删除空桶 |
| `POST /api/v1/buckets/{bucket}/purge` | 清空并删除，返回 task_id |
| `POST /api/v1/buckets/{bucket}/transfer/preview`、`POST /api/v1/buckets/{bucket}/transfer` | 预览 / 执行项目转移 |

管理员通过 `GET/POST /api/v1/domains` 列举或创建自定义域名的 `{host,bucket_id}` 绑定，`DELETE /api/v1/domains/{host}` 删除绑定。`host` 只接受主机名，按小写保存。一个域名只能指向一个桶，S3 匿名读取和 Web 公共读共用这份绑定。

`GET /api/v1/buckets/{bucket}/settings` 同时返回 `metadata_journal_enabled`，托管 S3 和本地后端均返回 boolean。保存时可携带该字段，省略则沿用原值。`metadata_journal` 返回捕获代次、业务序、已发布序、待同步条数和初始扫描状态，序号与计数使用十进制字符串。日志默认关闭，首次开启会分页捕获已有对象，随后在对象发布事务内捕获变更。停用保留已有恢复点，停用期间有对象变化时重新开启会补建基线。

桶信息含 id、name、project_id、actions、status、revision、uploads_paused、public_base_url、CORS 和网站设置。统一保存携带读取时的 revision；并发改变返回 412。成员需要 bucket.settings，可改 CORS、网站与元数据日志。域名、公共 URL 和暂停新上传限管理员。

删除、清桶和转移限管理员，执行时提交预览返回的 confirmation 与精确 confirm_name。空桶删除要求桶内没有对象版本、残留流或上传历史。确认清桶后，任务会分批永久删除历史版本和删除标记。转移先暂停新上传并排空写入、multipart、额度预留，再检查目标额度、转移用量、清除旧桶授权，按目标项目范围重新计算权限；自定义域名和桶限额保留，成功后恢复新上传。已开始的 multipart 在暂停期间仍可完成。

### 图片处理

以下路径相对 `/api/v1/buckets/{bucket}/image-processing`。表单与导入使用同一份规则验证，变更按桶修订号提交；同时编辑时应重新读取当前配置再应用修改。

| 方法与路径 | 用途 |
| --- | --- |
| `GET /styles` | 读取设置及样式页；支持 `prefix`、`after`、`limit` |
| `PUT` 根路径 | 提交当前修订号、策略和样式变更；不完整的自动映射或命名冲突不会部分生效 |
| `POST /preview` | 在指定配置修订和对象版本上预览待保存的规则，结果按当前读取授权返回 |
| `POST /styles/import` | 分析、预览或应用文本样式；返回行级错误和冲突 |
| `GET /styles/export`、`POST /styles/export` | 根据名称或前缀导出可重导入的样式文本 |

公开读取、短链接映射和 CDN 策略见[图片处理](image-processing.md)。

### 网站设置

默认关闭，index_document 默认 `index.html`，为 1～255 字节文件名；error_document 默认 `404.html`，为最多 1024 字节的桶内路径，空值使用内置 404。页面必须已存在且 public-read，不改变 S3 路由。域名绑定不会抢占其他桶，public_base_url 只用于生成链接，不配置 DNS/TLS。

### CORS 设置

每桶最多 100 条，同时作用于 S3 与公共读端口，不改变 ACL。字段为 origins、methods、headers、expose、max_age；origin 支持 HTTP(S) 或 `*`，methods 支持 GET/HEAD/POST/PUT/DELETE/OPTIONS，headers/expose 为头名或 `*`。`[]` 关闭。Web 可填入预设；匹配规则见 [S3 CORS](s3-compatibility.md#cors)。

## 存储额度

`GET/PUT /api/v1/quotas/{scope_type}/{scope_id}` 读取 / 完整替换 project 或 bucket 额度。上限为 logical_bytes_limit、inflight_bytes_limit、bucket_count_limit，非负十进制字符串或 null；null 不限，`"0"` 为零。桶只设置 logical_bytes_limit，写操作限管理员。

逻辑用量按当前对象原始大小计算，去重和压缩不抵扣。接收前预留、覆盖抵扣旧版本、发布时转为已用；在途预算另含未完成分片及并发覆盖。降低额度不删文件，不增加用量的替换仍可执行。超额返回 403 QuotaExceeded。

桶账本需 storage.inspect。项目的完整汇总只向具有全项目范围的成员显示；受限成员仍可看项目共享上限，其他汇总为 null。受限 Token 只能读取自己的桶账本。

## 媒体目录与检索

`GET /api/v1/buckets/{bucket}/objects` 需 bucket.list，返回 items/prefixes/next_cursor/layout/search_mode；对象版本为 id UUID。

| 参数 | 取值 |
| --- | --- |
| prefix / recursive | 路径前缀 / 是否展开子目录 |
| q / mode / search_in | 搜索词；contains/prefix/exact；name/path |
| category / public | image/video/audio/document/archive/other；true/false |
| min_size / max_size | 原始字节范围，含边界 |
| since / until | RFC3339 更新时间范围，含边界 |
| sort / order | name/size/modified；asc/desc |
| after / limit | 上页 next；每页 1～200，默认 100 |

前缀和完整路径区分大小写，q 接在 prefix 后；包含搜索不区分大小写，通配符按普通字符处理。无法提取连续三个文字/数字时改为路径前缀，响应明确 search_mode。无筛选的名称升序使用虚拟目录，其余为平面文件列表，不推算文件夹大小。

图库索引在数据库迁移中建立，服务启动后即可使用搜索、筛选和排序。查询预算 2 秒，目录摘要与对象变更同事务更新。

### 预览与下载

| `GET /api/v1/buckets/{bucket}/object` 后缀 | 用途与权限 |
| --- | --- |
| 无 | 详情和可用预览类型，bucket.list |
| `/content` | 原文件；preview 控制安全内联，object.read |
| `/thumbnail` | PNG 缩略图，每次验证 object.read |
| `/text` | 最多前 64 KiB 的安全文本，object.read |

均用 key/version 绑定当前对象，覆盖后旧版本返回 412。图片、音频和视频按允许的 MIME 明确加载；HTML/SVG 不嵌入，XML 等按文本显示。下载带 nosniff、sandbox CSP 和 private/no-store；支持 Range 与条件读取。服务端缩略图受[输入、像素和内存限制](image-processing.md#大图缓存与媒体库)，失败保留类型卡片，不自动下载原图。

## 对象操作

`POST /api/v1/media/actions`：bucket、action、objects；每项 `{client_id,key,version,target_key?,target_version?}`。跨存储复制或移动还要显式提交 `confirm_storage_migration:true`。最多 1000 项、共享两个操作名额、60 秒请求期限。HTTP 200 返回 results，须逐项检查 status/code/output_version/task_id/replayed。

| action | 权限与语义 |
| --- | --- |
| delete | object.delete；解除引用，按正常 GC 回收 |
| private / public-read | object.acl |
| copy | 源 read、目标 write；默认私有，公开副本另需目标 acl |
| move | 源 read/delete、目标 write；保留 ACL，公开对象另需目标 acl |
| metadata | 源 read/write；公开对象另需 acl，产生新版本 |

复制/移动使用 target_bucket 和逐项 target_key；替换目标须提供 target_version。源/目标变化返回逐项 412。复制仅复用引用；同项目移动按逻辑净变化记账，跨项目受目标额度约束。源桶与目标桶绑定不同 storage 时，未确认返回逐项 409 `StorageMigrationConfirmationRequired`；确认后返回逐项 status 202 和 task_id，创建 `storage_migration` 后台任务，将区块重新编码到目标存储。跨存储复制不共享去重，移动只在目标发布成功后退休源对象；任务失败会保留源对象。

client_id 是调用方 UUID。成功回执与变更同事务提交；同身份、同参数重试返回回执，参数不同返回 409 IdempotencyConflict。已确认失败的新尝试使用新 ID，未知结果保留原 ID。重试仍检查实时权限，回执按 task_retention 清理。Web 每批 20 项、选择限当前页；关闭浏览器不保留未确认的操作编号。

## 数据复制

内部桶复制在同一后端复用可用物理来源，跨后端按区块、区块包和 raw 整文件传输，共享引用只传一次。raw 大文件保存分片检查点，恢复时核对已确认分片和完整结果。外部桶之间复制普通 S3 对象，不访问对方的内部物理来源。创建和执行均检查源读取、目标写入权限；全桶/prefix 需要源列举权限，Move 另需源删除权限，除 `ignore` 外均需目标 ACL 权限。

已确认相同的目标正文可以复用，权限和元数据仍按任务选项处理。相等判断使用物理引用、可用的内容摘要或此前成功复制的源版本与目标版本回执，不只比较 ETag 和长度；无法证明相同的已有目标按冲突策略处理。

| 方法与路径 | 说明 |
| --- | --- |
| `POST /api/v1/replications` | 创建任务，返回 202 和 `{task_id}`；可带 UUID 格式的 `Idempotency-Key`，同一用户以相同输入重试会得到原任务 |
| `GET /api/v1/replications` | 当前用户创建且仍可访问的任务；`after`/`limit` 分页，默认 50、最多 100，返回 `replications`/`next_after` |
| `GET /api/v1/replications/{id}` | 任务 `state`、`phase`、`options`、`progress` 和错误 |
| `GET /api/v1/replications/{id}/items` | 逐对象结果，`after`/`limit` 分页，返回 `items`/`next_after` |
| `POST /api/v1/replications/{id}/command` | JSON 字符串 `"pause"`、`"resume"` 或 `"cancel"`，返回 202；取消保留已完成项目 |

创建正文包含 `source_bucket`、`target_bucket`、`operation`（`copy`/`move`）和 `scope`。`source_external`、`target_external` 默认 `false`；设为 `true` 时相应 UUID 指向已登记的外部存储桶。支持内部桶之间复制/移动、内部桶与外部桶双向复制、外部桶之间复制。范围为 `{selection:"all"}`、`{selection:"prefix",prefix:"photos/"}` 或 `{selection:"objects",keys:["photos/a.jpg"]}`。明确路径最多 1,000 条，每条最多 1,024 UTF-8 字节，重复路径拒绝。`target_prefix` 默认空串，prefix 选择会用它替换源 prefix，其余选择会在原 key 前添加它。单个明确路径可改用 `target_key`，此时 `target_prefix` 必须为空。保留大小写、重复斜线、百分号和 `..`，不按文件系统路径归一化；同桶重叠范围或覆盖所选来源会被拒绝。外部连接的 prefix 始终限制该任务的访问范围；不同外部记录指向同一可识别路径时也检查重叠。

`conflict` 为 `report`（默认）、`skip` 或 `overwrite`。`permissions` 为 `inherit`（默认）、`ignore`、`public_read` 或 `private`，独立于正文覆盖策略。`ignore` 在内部桶使新对象私有，覆盖时保留目标发布当时的权限；对外部桶不发送 ACL 请求或 ACL header，新建/覆盖遵循目标服务器默认权限。外部权限映射仅涉及对象 ACL，不复制账号、桶策略或 IAM；不支持读取 ACL 的来源不能选择继承。正文相同仍会核对元数据和权限，全部一致才跳过；正文冲突不改变 ACL。对已有外部正文单独修改权限需要可固定的目标版本，否则报告 `target_acl_unfenced`。内部 Move 仅在目标发布与权限确定后，原子删除仍匹配预期版本的来源。

内部来源在扫描前启用持久变更捕获，按有界批次交替扫描和传输。扫描使用固定的 key 上界，结束后等待正在提交的发布事务，再关闭本次捕获并处理增量；此前提交的新增、覆盖、元数据、ACL 和删除均纳入范围，之后的变更不属于本次任务。`captured=true` 表示使用内部捕获，`sealed=true` 表示本次范围已关闭，`catchup` 为增量阶段。同一 key 的待处理变更合并；已完成输出只有仍匹配本任务回执时才可作为受管理目标继续更新。其他目标变化仍受冲突策略和版本检查保护。

`propagate_deletes` 默认 `false`：源删除撤销未发布的旧工作，保留已完成目标。内部 Copy 可设为 `true`，额外需要目标删除权限；只删除本任务写入且仍匹配的目标，不删除预存的目标独有对象。Move 和涉及外部桶的任务不接受此选项。暂停保留检查点与来源保护，恢复重新检查权限和存储配置；部分失败或取消不会回滚已完成文件。任务列表可能因权限过滤返回空页，只要 `next_after` 非空就可继续翻页。任务结束后重新复制可使用新的幂等键。

外部来源按有界页面传输后追加一轮列举和对比，`compare` 表示再次扫描。外部 S3 不提供本部署的提交屏障，`captured=false`；两轮观察不能保证覆盖持续并发写入的所有版本，也不构成强一致切换。最终冲突、失败和未知结果仍逐项报告。

外部复制按对象传输普通 S3 内容，群集正文由 worker/node 直接读写。外部目标的非空对象使用 Multipart，保存上传 ID、分段回执和 SHA-256；恢复核对已确认边界，完成前核对完整分段清单，正文校验与权限确认完成后才记录成功。目标必须正确支持条件写、固定来源读取和相同分段号重试，能力不足或回执不一致会失败并保留源对象。创建 Multipart 的响应丢失时可能留下无法确认 ID 的空上传；再次创建后的项目结果带 `upload_cleanup_pending`。取消只终止已记录的上传，不推测其他上传的所有权。仍被任务引用的外部连接不能删除。

内部桶导出保护来源版本及其物理引用。chunks/pack 按原存储格式解密、解压并校验后输出普通对象；raw 保存完整来源校验得到的分段证明，重读时逐段核验，跨进程恢复复用已确认记录。捕获关闭后的 Copy 使用已记录的来源版本、元数据和权限，即使来源随后被替换也可完成该版本；任务授权仍实时检查。Move 始终只删除仍匹配预期版本的来源。已知的未完成外部上传在冲突或取消时清理。

外部对象导入按目标内部后端的 raw/chunks、压缩与加密配置写入持久分段，封存后将映射追加到任务候选；恢复保留已确认分段，只重试未确认部分。全部分段验证后，检查目标版本、元数据、权限、任务授权和配额，再原子发布目标。导入自行计算内容摘要，不把外部 ETag 当作 MD5；多段对象使用组合校验和。外部来源的最终检查与内部提交不构成跨系统事务，来源随后变化需再次复制。涉及外部桶的 Move 不受支持。

## 存储冗余

以下路径相对于 `/api/v1/buckets/{bucket}/redundancy`。读取关系需要该桶的设置权限；创建、恢复和重新对账还会检查当前来源、目标及所选权限策略。内部目标管理者可以从目标桶查看、解除传入关系。

| 方法与路径 | 作用 |
| --- | --- |
| `GET` | 分页返回传入或传出的 `links` 与 `next_after`；支持 `after`、`limit` |
| `POST /preview` | 校验配置，返回来源和目标位置，不创建关系 |
| `POST` | 以相同配置创建关系，返回 202 和 `{task_id}`；支持 UUID 格式的 `Idempotency-Key` |
| `GET /{id}` | 查询 `revision`、`status`、进度、`queued_keys`、`confirmed` 及最近对账时间 |
| `POST /{id}/command` | 提交 `{revision,action,prefix?}`，返回 202；动作为 `pause`、`resume`、`retry`、`reconcile` 或 `remove`，仅对账可指定来源前缀 |

创建和预览使用 `target_bucket`、`target_external`、`target_prefix`、`mode`、`permissions`、`propagate_deletes`、`max_pending_keys`。默认模式为 `asynchronous`；同一部署内的独立后端也可选 `synchronous`，外部目标不接受此模式。每条关系最多保留的不同待处理键默认 4096，可选 1–1000000。权限选项与数据复制相同，缺省时内部目标继承、外部目标不传递。删除传播仅适用于内部目标。解除完成前目标命名空间仍由关系占用；解除不会清理已发布副本。

## 镜像回源

`GET /api/v1/buckets/{bucket}/mirroring` 返回 `{revision,config}`，要求桶设置权限。`PUT` 接受相同结构，保存时核对修订，过期编辑返回 412；还需要近期认证。规则默认关闭，首次 GET 可流式返回并保存到目标桶，HEAD 和 LIST 不访问源站。读取、Range、删除和恢复边界见[镜像回源](bucket-mirroring.md)。

| 配置 | 默认值和范围 |
| --- | --- |
| `enabled`、`rules` | `false`、空列表；最多 64 条，按顺序使用第一条匹配规则 |
| `connect_timeout_seconds` | 10，范围 1–300 |
| `header_timeout_seconds` | 30，范围 1–3600；也用于跟随请求等待填充 |
| `idle_timeout_seconds` | 60，范围 1–3600；正文无进展超时 |
| `negative_ttl_seconds` | 30，范围 0–3600；0 关闭源站 404 缓存 |
| `max_object_size` | `null`；可配置正整数字节数，仍受接收上限和桶配额限制 |

每条规则包含唯一 `id`、`name`、`prefix`、`strip_prefix`、`add_prefix`、`public_read`、`source` 和可空 `backup`。空前缀匹配全部；路径映射不改变目标键。`public_read` 默认 false，开启还需要桶 ACL 权限，允许匿名触发并将目标保存为公开对象。

HTTP 源使用 `{type:"http",url,allow_http,allow_private,follow_redirects,headers}`；后三个布尔选项默认 false。私网访问需要管理员权限，环回、链路本地和云元数据地址始终禁止。重定向最多三次且只能同源。`headers` 为固定请求头映射，读取配置仅返回 `header_names`；更新时省略可保留相同规则 UUID 和 URL 的旧值，空映射表示清除，更换 URL 必须重新指定。秘密随部署凭据加密，不回显到任务或预览。

S3 源使用 `{type:"s3",external_id,prefix?}`，引用同项目内有读取授权且启用的外部存储桶。主、备用源各自的 `prefix` 默认空，按原样接在规则映射后的键名前，不补 `/`；不超过 1024 字节且不得包含 NUL，拼接后的键仍受 S3 长度限制。实际位置为外部连接目录（非空时加 `/`）+ 来源 `prefix` + 规则映射键。预览和探测返回的 `source_key` 包含来源前缀，相对于外部连接目录。备用源只用于尚未输出正文时遇到的不存在、限流、超时或暂时不可用，认证失败不切换。现有对象不自动刷新，失败填充不发布半成品；启用回源时删除目标键会留下持久屏蔽。

`POST /api/v1/buckets/{bucket}/mirroring/preview` 接受 `{key,config}`，返回 `enabled`、匹配的 `rule_id`、`source`、`source_key` 和 `public_read`。该操作只计算路径，不访问源站、不创建对象。

`POST /api/v1/buckets/{bucket}/mirroring/test` 接受 `{revision,config,key,backup:false}`，核验规则、权限和修订后，从单容器实例或 control 发送 HEAD。返回 `rule_id`、`backup`、脱敏的 `source`、`source_key`、可空 `size`、可空 `content_type` 和 `elapsed_ms`。不读取正文、不退回 GET、不创建目标对象；需要近期认证。`backup:true` 只探测匹配规则的备用源。

`GET /api/v1/buckets/{bucket}/mirroring/tasks?limit=50&token=CURSOR` 返回 `{items,next_cursor}`，只包含该桶的镜像回源任务；`limit` 为 1–200。需要桶设置权限，不授予全局任务管理权限。`POST` 同一路径接受 `{task:UUID,resume:BOOL}`，`false` 暂停，`true` 继续，成功返回 204；需要近期认证，只接受该桶的回填任务。任务明细包含完整读取的 `source_bytes`、可空 `source_size`、`phase` 和 `published`，额外范围读取使用 `range_requests`、`range_bytes` 单独统计。

`GET /api/v1/buckets/{bucket}/mirroring/blocks?after=KEY&limit=50` 返回 `{keys,next}`，按对象键分页，`limit` 为 1–100。`POST /api/v1/buckets/{bucket}/mirroring/unblock` 接受 `{key}`，成功返回 204。两者要求桶设置权限，解除屏蔽还要求近期认证；解除只允许新的填充，旧任务不会重新取得发布权。

保存规则的授权在后台持续核验。退出登录不会停用规则，但维护者被停用、权限修订变化或源连接失效后不能继续填充，需由有权用户重新保存。规则修订、普通上传、复制、Multipart 完成和删除都会在发布时重新检查；回源不会覆盖其间新写入的对象。每桶最多保留 128 个活动填充，等待容量和失败退避返回可重试错误。

## 智能分层

桶设置权限允许访问 `/api/v1/buckets/{bucket}/tiering`。热层使用桶当前的内部后端，`policy.cold_storage` 指定另一个已启用的后端。两端均可使用 S3 或 Mokyu 存储群集；绑定同一群集的两个后端属于同一故障域。冷端须与热端及有关联的冗余副本位置独立。

`POST /api/v1/buckets/{bucket}/tiering/state` 接受当前 `revision` 和 `action`。`pause` 暂停新迁移和位置切换，保留复制进度和校验回执。`resume` 恢复自动判断，仍满足策略的在途迁移从原进度继续。`drain` 将该桶使用的冷单位搬回热端。`disable` 在冷位置及在途依赖解除后关闭策略。修改冷后端同样需要先排空该桶。读取直接访问当前位置，不等待后台升热。

`GET /api/v1/buckets/{bucket}/tiering/usage?unit=raw` 按物理 ID 返回用量，可用 `after`、`limit`（1–256）继续翻页；`unit` 可选 `chunk`、`pack`、`raw`。同一桶内共享的物理单位只列一次，整包的成员不另计。`hot_bytes`、`cold_bytes` 包含确认写入的额外副本，`duplicate_bytes` 和 `retiring_bytes` 是其中的临时双份和待回收部分，不能再次相加。`unconfirmed` 表示未确认的写入仍可能占用更多空间。跨页统计反映查询期间陆续观测到的位置；物理用量不改变对象逻辑配额。具有 `bucket.settings` 权限的用户可在桶详情的「智能分层」中统计用量并查看迁移阶段。

| 方法与路径 | 作用 |
| --- | --- |
| `GET` | 返回热端、当前策略、状态和修订号；未配置时 `policy` 为 `null`，修订号为 0 |
| `POST /preview` | 接受 `{revision,policy}`，校验位置和读取能力，不保存 |
| `PUT` | 保存与预览相同的配置，修订号冲突返回 409 |
| `GET /units` | 仅实例管理员或具有完整管理权限的 API Token 可查看候选明细。最近读取和降冷原因综合所有引用桶的活动。支持 `unit=chunk\|pack\|raw`、UUID 游标 `after` 和 `limit`（1–128） |

策略分别配置无读取时长 `cool_after_seconds`、升热观察窗口 `observation_seconds`、读取次数门槛 `promote_reads`、最短驻留时长 `residency_seconds`，以及并发数 `parallelism` 和每秒搬运预算 `bytes_per_second`。共享来源必须满足所有引用桶的策略；包成员随整包移动，读取某一成员不会增加其他成员的热度。

## 上传与传输中心

| 方法与路径 | 用途 |
| --- | --- |
| `POST /api/v1/buckets/{bucket}/uploads` | 按 client_id 幂等创建。新任务返回 201，重复请求返回 200，两者都带任务详情。参数为 key、file_name、size、content_type，可选 modified_at、public_read、overwrite |
| `GET /api/v1/uploads`、`GET /api/v1/uploads/{id}` | 分页目录 / 详情及存储落盘状态 |
| `GET /api/v1/uploads/{id}/parts` | 已接收分片及 SHA-256，每页最多 1000 |
| `PUT /api/v1/uploads/{id}/parts/{number}` | 原始字节和 Base64 `X-Content-SHA256` |
| `POST /api/v1/uploads/{id}/complete` | 完整有序清单 `{parts:[{number,etag,sha256}]}` |
| `DELETE /api/v1/uploads/{id}` | 终止上传 |

上传使用现有 multipart/配额/发布流程，不下发 S3 secret。默认每片 16 MiB，随文件大小增大以符合最多 10000 片、每片最多 5 GiB。列表支持 bucket/state/source/own/after/limit，每页最多 100；来源为 web/s3。

Web 发起者才能续传自己的上传；管理员可查看和终止其他上传。刷新后重新选择原文件，并核对已接收部分的完整校验和。完成仅表示对象已发布；remote_state 区分本地已保存与存储已就绪，上传缓存恢复要求见[备份材料](deployment-and-recovery.md#备份材料)。

## 存储群集

以下入口仅限 `single_control`、`cluster` 的管理员或 system Token；写入要求最近认证，Cookie 请求还需 CSRF。存储群集使用独立修订，冲突返回 `OperationAborted`，客户端应重新读取后核对，不能自动覆盖新设置。

| 方法与路径 | 请求与响应 |
| --- | --- |
| `GET /api/v1/storage-clusters` | 返回 `{defaults,clusters,devices}`；包含策略、清单、人工状态、最近容量报告和待接管线索，不返回节点凭据 |
| `POST /api/v1/storage-clusters` | `{name,policy?}` 创建群集，返回完整群集记录 |
| `PUT /api/v1/storage-clusters/{id}` | `{revision,name,policy}` 更新名称与完整策略 |
| `POST /api/v1/storage-clusters/{id}/members` | `{revision,media_ids}` 加入已登记介质；允许数量尚未满足布局，已有旧布局须另行核对 |
| `POST /api/v1/storage-clusters/{id}/groups` | `{revision,media_ids}` 按完整组合启用；校验逐成员用途、运行权、容量及独立故障域 |
| `PUT /api/v1/storage-clusters/{id}/members/{media}` | `{revision,state}` 设置 `available`、`paused` 或尚未分配的主存储 `spare` |
| `POST /api/v1/storage-clusters/{id}/fragments/{fragment}/repair` | 管理员近期验证后创建或续接分片修复任务，返回 `{task_id}`；异步核验，健康片不改写，确认损坏后从有效主副本写新片并切换回执 |
| `POST /api/v1/storage-clusters/takeover` | 管理员近期验证后提交 `{name,media_ids}`，核对原群集历史并接管介质，返回群集记录；不解锁业务元数据 |
| `GET /api/v1/storage-clusters/{id}/recovery-sources?media=UUID&after=UUID` | 管理员分页查看恢复命名空间；`media` 必填，`after` 可省略，返回 `{entries,next}`，每页最多 100 项 |

群集配置状态包括 `waiting_members`、`waiting_layout`、`waiting_probe`。启用组合不代表后端已通过验证；原生后端在启用时执行实际写入与读回探针，通过后可用于桶。`capabilities` 分别报告读写、Range、Multipart 和暂存能力；原生后端的 Multipart 与共享分片暂存尚未开放。策略结构、默认值和配置限制见 OpenAPI 及[存储群集](storage-clusters.md)。

## 存储

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/storages` | 列出存储；返回 id、name、type、连接范围、prefix、block_key_id、三项并发上限、profile_revision、cluster_id、capabilities、enabled、created_at、updated_at，不返回凭据 |
| `POST /api/v1/storages` | 创建存储；请求包含 `{name,type,initialize,cluster_id?,path?,endpoint?,bucket?,region?,prefix?,block_key_id?,access_key?,secret_key?,profile?}`，type 为 `local`、`s3` 或绑定群集的 `mokyu`；`initialize` 必须明确为 `true`，profile 使用完整 typed storage profile |
| `PUT /api/v1/storages/{name}` | 修改连接字段、prefix、block_key_id 或 enabled；name 和 id 不可修改；切换 type 需单容器维护状态并排空上传、任务及待写来源，核对目标 meta 后保存，成功后须重启；并发、压缩、区块包、缓存和维护预算通过 profile 保存 |
| `POST /api/v1/storages/{name}/check` | 读取并核对已有 `mokyu.json`，无请求体 |
| `GET /api/v1/storages/{name}/profile` | 读取该 storage 的 typed profile；CDC 联动开关、单容器 write_durability、合并等待 write_flush_interval、积压阈值 write_backlog_max_age、后台调度 background_scheduling、公开快照 public_cache_validation / public_cache_refresh_interval / public_cache_max_age、独立 CORS 后台缓存 cors_cache_enabled（公共读 background 时强制生效）、来源快照 read_source_validation / source_validation_max_age、额外摘要 read_integrity、连接超时、重试、压缩、pack、cache、integrity、配额与生命周期字段均在 profile 内 |
| `GET /api/v1/storage-profile-presets?type=local\|s3` | 新建存储可用的三套读写模板及实际运行限制；群集只接受 s3 |
| `GET /api/v1/storages/{name}/profile/presets` | 返回模板、当前匹配的 `selected`（自定义为 null）及 `constraints`；不包含密钥 |
| `POST /api/v1/storages/{name}/profile/preview` | 管理员提交完整 profile 草稿；返回 `profile`、`changes[{field,before,after}]`、`selected`、`effects`、`constraints`；不保存配置，revision 过期返回 409，Cookie 请求需 CSRF |
| `PUT /api/v1/storages/{name}/key` | 设置或清除 `{key?}` 形式的 block key 绑定；返回新的 profile revision |
| `POST /api/v1/storages/{name}/rewrite` | 对存量物理编码执行 `preview`、`start`、`status`、`pause`、`resume` 或 `retry`；`start` 必须提交预览 confirmation |
| `POST /api/v1/storages/{name}/unpack` | 对指定 pack 执行 `preview` 或 `start`；请求 `{action,pack_id,confirmation?}`，start 必须提交预览 confirmation |

`local` 请求使用 `path`（省略时为 `/data/storage`），`s3` 请求需要 endpoint、bucket、region、access_key 和 secret_key；prefix 默认为空。创建前目标命名空间必须为空并写入身份标识。更新连接信息只接受与已有身份标识匹配的目标，不会为缺失的 `mokyu.json` 初始化目标；凭据只用于写入，响应不会返回明文。存储名称为 1～128 字节且不能含 `/` 或控制字符，endpoint 必须是无查询串或片段的 HTTP(S) URL。

创建桶时，零个启用存储会失败，一个启用存储会自动绑定，多个启用存储必须在请求中提供 `storage_id`；桶绑定后不可更改。同一存储内的桶共享去重，不同 storage 之间不共享。群集模式拒绝 local 存储。存储管理限管理员或 system Token，并按通用约定要求最近验证密码。

`storage_id` 表示逻辑存储后端；物理对象位置使用 `location_id`，不会把物理位置 UUID 当作存储名称或桶绑定。区块编码和 pack 的 block key 字段统一为 `block_key_id`。

存储类型切换未满足单容器维护状态或排空条件时返回 `409 StorageNotDrained`，不会改变连接；成功后当前进程要求重启。请求中的 type、字段组合或存储名称无效时不会写入数据库；存储不存在、命名空间非空、`mokyu.json` 缺失或身份不匹配也会拒绝操作并返回错误。确认具体错误时使用响应中的 `code` 和 `request_id`；不要通过重复创建来初始化已有存储。

## 存储洞察

| 方法与路径 | 内容 |
| --- | --- |
| `GET /api/v1/usage/summary` | bucket 或 project 范围快照与容量历史 |
| `GET /api/v1/usage/runtime` | 管理员可见的运行历史、本地缓存、待上传及近期任务 |
| `GET /api/v1/storage/packs`、`GET /api/v1/storage/packs/{id}` | 授权范围的区块包及成员分页 |
| `GET /api/v1/storage/packs/{id}/objects` | 当前引用文件，另需 bucket.list |
| `GET /api/v1/buckets/{bucket}/object/chunks` | 需 `storage.inspect`，按 key、version、after、limit 分页。`uuid` 是逻辑区块或 raw 载体的持久 UUID，包成员的 `pack_uuid` 标识所属区块包。`id` 和 `pack_id` 保留数据库原生标识。首页的 `total_items` 统计该版本的全部区段 |

### 容量快照

按当前 storage.inspect 权限确定范围，省略时管理员看全局、成员看全部获授权桶。成员不获得未授权桶引用、完整共享包大小、全局成员序号或密钥标识。

空间口径：R 为原始逻辑量，U 为范围内引用区间并集，D 为先项目间、再桶间均分的内容归属，A 为所选物理来源编码占用的分摊。`R-A=(R-U)+(U-D)+(D-A)`，分别为范围内去重、共享内容和编码节省；U 跨桶不能相加，节省可能为负。归属用于说明空间，不用于收费或逻辑配额。

无远端来源时计入 pending，A 和编码节省为 null。全局 physical 区分当前来源、过渡副本、待回收与未确认来源；只统计数据库索引，不含提供商对象版本、未知存储对象或账单规则。

页面读取后台快照；collecting 表示首次收集中，as_of 是实际采集时间，失败保留旧结果并显示 stale。历史采样有上限和保留期，进程重启处分段，无采样不造趋势。

## 运行状态

`GET /api/v1/system/status` 与 `cli status` 相同，提供进程、连接池、资源预算、读写名额、存储 read/upload/control 队列和目录索引状态；`cache_jobs_active` 为当前缓存填充/清理任务数；`credential_activity` 返回凭据使用时间队列的 `entries`、`pending`、`completed`、`dropped`、`failed`，计数按进程累计，completed 包含已检查但尚未到五分钟回写间隔的记录；`public_read_cache` 返回公开快照的 `limit_bytes`、`used_bytes`、`entry_limit`、`entries`、`pending_checks`、`pending_refreshes`、`hits`、`refreshed`、`failed` 和 `skipped`；pending_checks 为旧有异步校验／填充，pending_refreshes 为通知触发的驻留刷新，失败不延长成功验证期限，已淘汰但仍被请求或队列持有的条目持续计费；扩充额度与正文共用总预算，`response_cache.public_bytes`、`public_limit_bytes` 分别表示实际扩充用量和上限，`metadata_bytes`、`entry_limit` 表示正文索引已计费额度和条数上限；正文 `hits` 包含直接响应和编码输入复用，`misses` 记录目标表示查找失败，同一请求可能同时增加两者；存储状态的 `source_cache` 返回来源健康快照的 `limit_bytes`、`used_bytes`、`entries`、`hits`、`refreshed`、`failed` 和 `skipped`，额度包含在途读取持有的条目，失败不续期；`cors_cache` 返回共享策略数 `entries`、桶关联数 `buckets`、待处理数 `pending`、`hits`、`parses`、`invalidated`、策略淘汰数 `evicted`、关联淘汰数 `bucket_evicted`、`refreshed`、`failed`、`bypassed` 和字节额度，`live_bytes` 包含已淘汰但仍被请求或响应头持有的规则额度；`upload_cache.raw_processing` 提供后台 raw 去重的 `pending`、`failed` 和 `bytes`，失败记录保留并重试，不影响已有独立来源；`upload_cache.raw_uploads` 用同样三个字段表示必须排空的 raw 来源，既有待上传工作不因关闭缓存而丢弃；`upload_cache.buffered_files` 返回待同步 raw 的 `pending`、`bytes` 和 `oldest`，`upload_cache.buffered_chunks` 用相同字段返回待同步区块（bytes 为原始大小），同步失败保留待办；`upload_cache.fallbacks` 和 `upload_cache.rejections` 分别统计本进程缓存不可用时的同步回退与策略拒绝次数，重启清零。`GET /api/v1/system/config` 提供脱敏配置、来源、值模式和重启要求，不读取秘密文件内容；来源由 `origin` 标识，值模式由 `value_mode` 标识。

其中 `file_delivery` 返回 `x_accel_redirect`、`x_sendfile`、`planned_bytes` 和 `application_fallback`，仅统计本进程选择交付或回退的次数。计划字节不等同客户端实际收到的字节；代理的传输及错误统计需从代理取得。profile 的交付协议与前缀规则见[配置参考](configuration.md#storage-profile)。

`upload_cache.write_memory` 返回 `capacity` / `used` 字节额度，含发送中尚未释放的 RAM 正文；`buffered_files` 与 `buffered_chunks` 各自的 `volatile` 是待排空 RAM 来源数；已丢失来源通过 `/api/v1/maintenance/quarantines` 查询，启动日志同时报告数量，不会被计作已排空的健康数据。

运行计数本进程累计、重启归零：HTTP started/completed/active/failed/canceled、4xx/5xx、字节及延时；缓存命中/查找、存储请求/字节、GC 成败。失败率为 `(failed+canceled)/completed`，耗时分位数是倍增直方图的近似上界。统计不是账单或逐请求日志；Linux RSS 也不等于含页缓存的容器内存。

存储诊断区分后端 permission/timeout/missing/other、内容 length/authentication/decompression/hash/metadata/missing_key，以及索引缓存丢失、无效、回退和 pending_unavailable。共享来源读取按实际物理尝试计数，各 HTTP 请求分别计失败；后端传输成功后的内容校验失败不会计入后端传输失败。队列 `waiting` 记录获取许可的耗时、完成和取消；外层超时导致的取消也计入 canceled。普通读取只更新内存诊断，不写诊断数据库。服务状态 counters 使用 `storage.*` 键，群集节点状态在 `io.diagnostics` 中提供同一计数；缺报节点不能当成零。

## 控制设置

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/runtime-settings` | 列出数据库中的 runtime settings 分组和 `restart_required` 状态 |
| `GET /api/v1/runtime-settings/{section}` | 读取一个 runtime settings 分组 |
| `PUT /api/v1/runtime-settings/{section}` | 管理员按 revision 替换一个分组；Web 设置也使用 `section=web`，值按当前 Rust schema 校验 |
| `POST /api/v1/runtime-settings/{section}/reset` | 恢复一个分组的当前代码默认值 |

runtime settings 首次从空数据库启动时由当前配置生成，之后由数据库统一保存。保存后响应只标记需要重启的字段；监听地址、数据库连接、部署密钥和资源预算不属于此 API，重启前请求继续使用旧值。

## 群集注册

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/cluster/status` | 读取 deployment mode、enabled 节点数和 local storage 数 |
| `POST /api/v1/cluster/mode` | 在维护模式、工作已排空且独占运行权时切换 single/cluster，递增 mode revision；当前进程保持受限，必须重启 |
| `GET /api/v1/cluster/nodes` | 列出节点名称、角色、启用状态和最近 heartbeat |
| `POST /api/v1/cluster/nodes` | `{name,role}` 预创建 data/worker/node/storage/relay；同名节点拒绝，返回一次性完整 `node.json` |
| `POST /api/v1/cluster/nodes/{id}/key-rotation` | 提交当前 generation，请求节点在线轮换长期密钥 |
| `POST /api/v1/cluster/nodes/{name}/credentials` | `{confirm:true}` 轮换 data/worker/node/storage/relay 凭据；保留 UUID、递增代次、撤销旧会话与任务租约，返回新 `node.json` |
| `POST /api/v1/cluster/nodes/{name}/release` | 释放节点、撤销凭据并重新排队其任务 |
| `POST /api/v1/cluster/recover` | 使用 deployment key 确认恢复模式并释放待恢复节点；仅 control 可调用 |

单主控群集与多控制节点群集均提供部署和节点只读查询。`remote_nodes` 排除主控和已释放身份，`ready_controls` 和 `ready_relays` 分别统计可用主控与地区中继，`ready_data` 和 `ready_workers` 统计就绪的远端数据与工作能力，单主控的 `remote_work` 记录是否已交出共享任务。单主控的模式切换、节点登记、轮换及释放使用本机 CLI。`GET /api/v1/cluster/nodes/{id}/status` 的 `handoff` 显示节点的临时下线状态、当前修订及阻塞计数。地区中继准备下线时会等待正在转发的连接结束。对同一节点 `POST /api/v1/cluster/nodes/{id}/handoff`，提交 `{"action":"prepare","revision":0}`（修订取自当次查询）；`cancel` 取消准备，`resume` 恢复服务。修订过期返回冲突，应重新查询。离线节点需要重新连接并核对后才能完成交接。

远端节点丢失 `node.json` 时，在主控用 `mokyu cli cluster rotate NAME --confirm` 重发身份文件，保存到该节点的数据目录，再以原角色启动。节点凭据不会出现在 URL、列表或普通 API 响应中。

创建和轮换要求群集模式、管理员权限及最近验证密码；system Token 遵守相同管理权限。一次性交付的节点身份文件包含格式、部署信任根、签发证书、本节点的静态私钥和凭据，应作为秘密文件保存。名称为 1～128 字节，不含首尾空白、控制字符或 `/`。control 身份通过本机恢复流程管理。节点直连使用独立认证，见[节点 RPC](node-rpc.md)。

## 整理工作台与服务诊断

以下入口限管理员或明确签发的 system Token。

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/maintenance` | controls 中每项以 policy 标识策略，附带周期、当前/最近任务、下次检查、打包开关和排空状态 |
| `POST /api/v1/maintenance/{policy}/actions` | pause/resume/run；policy 为 pack/reuse/reclaim/repack/range/gc/cleanup |
| `POST /api/v1/maintenance/mode` | `{enabled}`；启用或退出维护模式 |
| `POST /api/v1/maintenance/pack-creation` | `{enabled}`；允许或停止新包生成 |
| `POST /api/v1/maintenance/flush` | 将已有上传缓存写入存储 |
| `POST /api/v1/maintenance/sweep` | 发起只读存储清查 |
| `POST /api/v1/maintenance/sweep/preview` | 根据已完成清查准备删除确认 |
| `POST /api/v1/maintenance/unpack/preview` | 单包 `{pack_id}` 或全部 `{all:true}` 拆包预览 |
| `POST /api/v1/maintenance/{operation}/execute` | `{preview_id,confirmation}`，operation 为 unpack/sweep |
| `GET /api/v1/keys` | 管理员密钥元数据；有效 block key 的 `nonce_capacity` 返回当前可预留比例、两个用途的十进制计数、近期时间估算及采样状态；诊断不可用时为空，不返回密钥材料 |
| `POST /api/v1/keys` | 只按名称和用途生成数据库密钥 |
| `POST /api/v1/keys/{id}/replace-preview` | `{target?,name?}`；预览全部当前关联存储及 profile revision，二者不能同时指定；缺省新建同算法密钥，预览十分钟有效 |
| `GET /api/v1/key-replacements/{id}` | 当前操作者的持久预览和可空提交结果；浏览器账号、个人 Token、CLI 节点相互独立 |
| `POST /api/v1/key-replacements/{id}` | 近期验证后原子提交；范围或 revision 改变返回 409；结果保留七天供同次重试，返回 `pending` 本机刷新未完成的存储及 `cluster` 标记 |
| `DELETE /api/v1/keys/{id}` | 撤销并删除未被任何 storage 或物理来源使用的数据库密钥 |

暂停在工作边界生效，已经发出的请求可完成。新包开关覆盖上传与所有维护路径；全部拆包需停止生成并等 preparing 包排空，未完成的全部拆包阻止恢复生成。旧载荷仍受 GC 宽限和最低存储期保护。

执行预览绑定账号/Token 和影响范围，十分钟有效，重复请求返回同一任务。破坏性 sweep 另需维护模式、排空操作及非空索引，每次删除前再次查询数据库。CLI 对应命令和恢复步骤见[维护参考](cli-reference.md#状态与维护)。

## 后台任务

`GET /api/v1/tasks` 支持 state/policy/bucket/storage/actor/token、分页游标和 limit（默认 50，最多 200），返回 items/next_cursor；policy 匹配 pack 任务的维护策略（如 reuse、range），其他任务匹配 task_type；storage 会筛选直接关联该后端存储或其存储桶的任务。`GET /api/v1/tasks/{id}` 返回 task_type、policy、状态、来源、发起者、处理计数、阻止原因及 detail。上传及拆包任务可返回持久区块和区块包 UUID。数据流版本沿用数据库原生标识。`POST /api/v1/tasks/{id}/actions` 提交 pause/resume。

单容器任务的 CLI 结果和巡检报告不含群集父子任务、节点与过期租约字段；执行令牌不作为公开任务字段返回。

状态为 queued/running/paused/completed/failed。暂停不回滚已提交批次；重启将 running 重排，paused 保持暂停。维护前提和策略可能阻止继续。任务创建成功只表示排队，不代表完成。`storage_migration` 的 detail 保存源/目标桶、对象版本、目标键和 copy/move 动作；可用同一任务接口查看、暂停和恢复。

## 完整性巡检

| 方法与路径 | 用途 |
| --- | --- |
| `POST /api/v1/integrity` | `{mode?,bucket?,key?}`；metadata/head/full，key 需 bucket |
| `GET /api/v1/tasks/{id}/issues` | after/limit/code，异常及分组，每页最多 200 |
| `GET /api/v1/tasks/{id}/issues/{issue}/objects` | 当前关联文件，每页 100；after 为返回的游标 |
| `GET /api/v1/tasks/{id}/report` | 已完成巡检的 JSONL 下载 |

metadata 检查对象映射与区块身份，head 增加存储存在性和长度，full 下载并认证、解压、校验 BLAKE3。pending 的本地唯一副本在所有模式下检查。巡检绕过可丢弃缓存、不修复或删除数据；不重算整文件 ETag，不覆盖活动上传或无引用块。在线扫描保存上界，期间变化可被跳过，不是瞬时一致性快照。

异常代码包含 remote_missing、length_mismatch、invalid_file_header、pending_unavailable、chunk_metadata、missing_key、authentication_failed、decompression_failed、hash_mismatch、object_metadata、mapping_gap、mapping_source、object_length。网络/权限/超时让任务 failed 并保留进度，不记作坏块。completed 仍须查看异常数。

报告首行为 `{type:"task",task:...}`，随后为 issue，完整末行为 `{type:"end",issues:N}`。中断或清理造成缺失时没有结束行。异常随已完成任务到期；failed/paused 不自动删除。

## 手工管理入口

`GET/PUT /api/v1/buckets/{bucket}/cors`、`POST /api/v1/cli`、`GET /api/v1/packs`、`GET /api/v1/packs/{id}`、`POST /api/v1/cache/flush` 和 `GET /api/v1/tasks/{id}/report` 已纳入同一 OpenAPI 合约；它们使用现有 control service 和统一权限边界。

页面为 Vue 静态资源，运行无需 Node.js。带内容哈希的资源可长期缓存，入口 HTML 和品牌素材需重新验证，私有 API 不缓存。三语按需加载、明暗主题与账户同步规则见[管理指南](management.md)。

### 节点报告与配置生效

群集只读查询要求管理员，但不要求最近五分钟重新验证密码；mode/release/recover 的危险操作规则保持不变。

| 方法与路径 | 返回内容 |
| --- | --- |
| `GET /api/v1/cluster/status` | 保留 mode/enabled_nodes/local_storages，增加按角色、联系、工作和配置状态统计的 nodes、分组生效汇总 settings 和 observed_at |
| `GET /api/v1/cluster/nodes` | `{items,next_cursor}`；支持 name/role/contact/work/configuration/section/after/limit，默认 50、最多 200，游标绑定筛选条件 |
| `GET /api/v1/cluster/nodes/{id}/status` | 节点身份和新鲜度、启动编号、资源与工作快照、最多 20 项当前任务及 more_tasks |
| `GET /api/v1/cluster/nodes/{id}/config` | 节点实际加载的脱敏 fields、加载时间 loaded_at、加载 revisions 和当前配置比较结果 |
| `GET /api/v1/cluster/settings` | sections 的生效计数和可分页 nodes；筛选方式与节点列表一致 |

节点查询用稳定 id；原释放接口仍以名称定位。`configuration` 为 applied/equivalent/restart_required/unknown；分组 settings 还可能为 not_applicable。equivalent 表示当前适用值相同但修订不同。`report_fresh=false` 的快照仍可查看，不能据此认定当前运行状态。`sampled_at` 是采集时刻，`received_at` 由数据库记录；任务清单查询当前数据库，不属于历史快照。

### 运行历史

`GET /api/v1/usage/runtime` 返回明确的 `scope`。single 的 `current/history` 延续进程指标；cluster 的本机字段为 null/空数组，`cluster.current/history` 返回后台汇总、窗口开始时间、预期/报告/有效差分节点数、gauges 和 rates，`stale` 标示汇总过期。`cluster.current` 为最新点，history 为其之前的点；两者合计受 limit 限制。缺少节点或差分基线时不外推为整个群集。

`GET /api/v1/cluster/nodes/{id}/runtime` 返回节点 history，包含 node_id、boot_id、sequence、数据库 received_at、单调 uptime_seconds、采样间隔和进程指标。两个接口都支持 `hours`（默认 24，1–168）和 `limit`（默认 2048，1–2048），只返回范围内最近的有限采样，按时间升序排列。群集查询使用主库、限制执行时间，只允许管理员读取，不要求近期密码重验。

## 来源隔离与复检

仅管理员可操作。`source` 为 `chunk`（独立编码）、`pack` 或 `raw`（原始文件）。`id` 是 encoding/pack 的正十进制字符串，raw 则使用原始来源 UUID，不是对象或逻辑 chunk ID。

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/maintenance/quarantines` | 必须提供 `storage_id`、`source`；`after` 为可省略的字符串游标、`limit` 默认 50，范围 1～200；返回 `{items,next}`，next 为下一页游标或 null |
| `POST /api/v1/maintenance/quarantine/preview` | `{storage_id,source,id}`；完整核查精确物理来源及命名空间，返回带确认词的维护预览 |
| `POST /api/v1/maintenance/recheck/preview` | 相同范围，目标须已隔离；预览不解除隔离 |
| `POST /api/v1/maintenance/{quarantine,recheck}/execute` | `{preview_id,confirmation}`；要求近期密码验证和对应会话 CSRF，返回 `{task_id}`；重复执行同一预览返回同一任务 |

预览绑定位置、profile、身份和隔离代次；过期或已变化返回冲突。任务复核当前授权和执行 token，事务内提交隔离状态、代次、结果和审计。复检须完整回源校验；接受或 HEAD 成功均不代表恢复完成。任务详情不返回内部授权依据或维护输入快照。隔离列表的 retired/deleting/deleted 项只供查看，不能复检为 ready。

没有单独的正文修复 API。普通 S3/Web 上传持有同存储、同长度及同 BLAKE3 的完整区块时，可以为仅有隔离来源的逻辑区块生成并完整验证新编码。沿用原上传权限和最终发布条件，不能通过 Copy 或解除隔离接口跳过回读。恢复审计使用 `source.recover`，记录逻辑区块、新编码及旧来源摘要，不包含正文或密钥。

运行设置 `requests` 包含 `cors_cache_size` 和 `cors_cache_entries`，分别限制每节点的 CORS 总内存和共享策略数量，保存后重启生效；后端 profile 的 `cors_cache_enabled` 可独立启用 CORS 后台验证。预算、失效与回源边界见[配置参考](configuration.md#cors-共享缓存)。


## 节点发现

群集的管理端口提供 `GET /api/v1/node/controls`。响应含签名的 control 清单，节点使用本地身份文件验证后直接连接相应节点地址。[节点 RPC](node-rpc.md)
