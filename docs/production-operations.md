# 生产日常运维与排查手册

## 交付批次汇总通知

用户要求发送时，模型从操作机连接当前生产 API 主机 jun-2（使用受控 SSH 别名），经回环提交日期即可。`startDate` 和 `endDate` 是 YYYY-MM-DD 格式的业务交付日，首尾均包含。同一天汇总时传相同日期。生产发布或主机切换后，先确认实际 Flyway 版本与路由。对该路由发只读 GET 时，HTTP 405 表示 POST 已注册，HTTP 404 需核对部署。接口复用 `ARCHIVE_INGEST_MONITOR_WEBHOOK_URL` 已配置的企业微信群机器人。

```bash
time ssh -o ProxyJump=none -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=yes "${ARCHIVE_PRIMARY_SSH_ALIAS:?请设置生产 API 主机的 SSH 别名}" \
  'curl --noproxy "*" -fsS --max-time 3 -o /dev/null http://127.0.0.1:8080/actuator/health &&
   curl --noproxy "*" --fail-with-body --silent --show-error --max-time 60 \
     -H "Content-Type: application/json" --data-binary @- \
     -w "\nHTTP %{http_code} in %{time_total}s\n" \
     http://127.0.0.1:8080/api/v1/delivery-notifications/success' <<'JSON'
{"startDate":"2026-11-25","endDate":"2026-11-27"}
JSON
```

区间覆盖批次创建、交付受理或有效任务日期命中的批次。发送要求这些批次整批交付，且所选交付单达到 `DELIVERED`。成品按最终成功任务的业务日期归日。正式群消息标题为「交付完成」，先显示区间总容量和包数，再按业务日列出交付实体、成品 GB 和包数，最晚完成时间以北京时间单独显示。不同厂商的同名实体带厂商编码。1 GB 按 10 亿字节计算。群消息超过长度限制时保留总量，并注明未展开的交付日或实体数。接口返回的全区间来源总量按 `data_id` 去重。 [新版生产验收](evidence/20261128-wecom-delivery-layout-release.json)

PostgreSQL 在一条只读 SQL 内检查批次、逐包核对最新成功 `oss.upload` 与 `ftp.download-verify` 的回读 size/SHA 和原始文件血缘，并返回总量及分组明细。服务依据流水线回读事实生成群消息。V32 回执表只记录日期区间、成功任务集合摘要、发送占位及企业微信确认。生产独立五项验收按实际回执确认。 [汇总 SQL](../delivery-server/src/main/resources/sql/delivery-success-report.sql) · [生产黄金验收](pipeline-maintenance.md)

慢调用按客户端整趟用时、回环 HTTP 和服务成功日志中的 `snapshotMs`、`webhookMs`、`totalMs` 定位。2026-11-28 在 V31 生产库只读复测 11 月 27 日 6,511 包，候选汇总 SQL 约 0.30 秒，经既有 SSH 入口到查询结果约 1.68 秒。 [通知性能复测](evidence/20261128-delivery-notification-query-timing.json)

- `200 SENT` 表示企业微信返回 HTTP 200 且整数 `errcode=0`，响应包含确认时间和汇总数量、字节。同一区间的同一任务集合再次调用返回 `200 ALREADY_SENT`。
- `400` 表示请求日期缺失、格式有误或区间倒置。`404 NO_DELIVERIES` 表示区间内无成品。
- `409 DELIVERIES_INCOMPLETE` 返回 `incompleteBatchIds`。`409 VERIFICATION_MISMATCH` 需先查回读与血缘。`409 NOTIFICATION_IN_PROGRESS` 表示相同汇总已有发送请求占位。
- `503 WECOM_NOT_CONFIGURED` 表示机器人配置不可用。`502 WECOM_NOT_ACKNOWLEDGED` 表示群端未确认。回执不明时先检查群消息，短时占位到期后才能再次手动调用。

## 授权后的全量批次续跑

同一批次的试跑独立外部核验通过后，可通过同一生产入口继续消费全部剩余包；真实预检仍必跑，已有提交先检查/核验，不重复 POST。`PROD_DELIVER_ALL=true` 启用此行为，`PROD_BATCH_WAVE_SIZE=100` 限制每轮最多 100 个包，最后的小尾批按实际剩余数提交。每轮内部保持实际 Worker 组的并发配置。

```bash
PROD_REUSE_SERVICES=true PROD_DELIVER_ALL=true PROD_BATCH_WAVE_SIZE=100 \
PROD_DELIVERY_BATCH=<原批次号> PROD_DELIVERY_DATE=<原业务日期> \
PROD_TARGET_COUNT=2 PROD_SUBMISSION_COUNT=1 PROD_OSS_URI='<原OSS URI>' \
./scripts/production-registry.sh archive-batch-jun
```

每个提交达到 DELIVERED 并通过 SOURCE_GET、TARGET_GET、FTP_GET、SIZE_SHA、NO_PARTIAL 独立验收后，及时回收对应执行机 Docker 工作卷 `ftp-verify` 下的下载副本。来源缓存的回收门槛仍为可用空间低于 75 GiB。默认保护所有未交付规划引用；取得用户低磁盘清理授权后，可用 `PROD_EVICT_VERIFIED_SOURCE_CACHE=true` 忽略其他批次未消费的规划引用，本批次未交付包和所有已建未完成任务引用继续受保护。删除前逐文件核对 size/SHA 并二次查引用，保存原验收日志摘要、白名单、删除与跳过审计。缺缓存时按原 URI、版本、size/SHA 从 OSS 重新下载。执行范围为当前 Docker 数据卷的精确路径，manifest、最终 OSS/FTP、数据库事实和租约继续保留。BLOCKED、缺失收据、SHA 不符、回收后空间仍不足 30 GiB 或跨组包会停止新增提交。2026-11-25 的额外回收授权只覆盖 jun-2 批次 8。

## 波次回放与分盘复测

生产单机全量续跑可显式设置 `PROD_ADAPTIVE_WAVES=true`。按目标 `vendorCode` 选择规划策略。Alibaba 以交付日期目录合并 FTP 已有包名及数据库日预留，并结合待领包、实际挂载空间和独立验收截止决定建议量。调用先核实已有提交与收据，首次最多两包。输出的 `wave-plan-<n>.json` 包含本次快照、上限、下一波和 FTP 维护提示，可以在本地只读复算。 [日期目录配额](#ftp-交付日期目录累计与配额)

```bash
python3 scripts/production-remaining.py --replay /path/to/wave-plan-1.json
```

分盘复测先核对工作卷和 FTP 目录是否确实对应独立设备。用 `observe-delivery.py --work-path <实际工作卷挂载目录> --ftp-path <FTP 成品目录>` 采样。保持并发 8、gzip 5、来源大小及缓存条件相当，比较独立验收包数/小时、整波耗时和 repair P90。验收日志记录 Docker 构建、容器运行、真实验收墙钟和三类 GET 累计时间，回收审计分别给出本地 size/SHA 复查及回收总时长。允许同组准备试验时，在建批前核对实际放置和空间，保留唯一准备入口与租约，记录源 OSS 读取字节和缓存命中。

## 1. 组件和事实源

jun-2 的独立外部验收容器使用最大 2 GiB 的 `/tmp` tmpfs，目标 OSS 临时包留在内存，容器结束即释放。八路、每包不超过 100 MiB 的并行验收预留主机内存；不把 Worker 的 merge/repair 工作目录搬入内存，也不缩减真实 GET 与 SHA 验证。低于规定资源档的机器须先核对内存容量；吞吐变化以完整轮次和独立验收的实际耗时记录。

生产 Compose 文件为 `deploy/docker-compose.production.yml`。PostgreSQL 是业务事实源；PowerJob 只触发准备、节点推进和跨日扫描。交付是否完成必须看 `delivery_submit`、`delivery_task`、`delivery_node` 和外部 OSS/FTP 文件，不能只看容器或 PowerJob 状态。

`ftp-june` 仅在 `COMPOSE_PROFILES=embedded-ftp` 时运行；复用已有外部 FTP 时保持 `COMPOSE_PROFILES=`，不要部署重复 FTP。以下 FTP 日志命令只适用于内置模式。

```bash
cd /opt/archive-delivery-platform
export COMPOSE_FILE=deploy/docker-compose.production.yml

docker compose -f "$COMPOSE_FILE" --env-file deploy/.env ps
curl -fsS http://127.0.0.1:8080/actuator/health
curl -fsSI http://127.0.0.1:7700
docker compose -f "$COMPOSE_FILE" --env-file deploy/.env logs --since 1h archive-server worker-1
docker compose -f "$COMPOSE_FILE" --env-file deploy/.env logs --since 1h postgres mysql powerjob-server
# 仅 embedded-ftp 模式执行：
docker compose -f "$COMPOSE_FILE" --env-file deploy/.env logs --since 1h ftp-june
```

重建 archive-server 后，现有 monitor-web 可能仍使用旧容器 IP；重载 `docker compose -f "$COMPOSE_FILE" --env-file deploy/.env exec -T monitor-web nginx -s reload`，再确认 `/monitor` 和限定 GET 监控查询正常。只读页面返回 502 不能当作业务交付失败或空桶。

不要执行 `docker compose down -v`、`reset-test-data.sh`、`docker system prune -a` 或清空 OSS/FTP 目录。普通停止使用 `docker compose ... stop`，不删除卷。

## 2. 按交付单排查

先取得 deliveryId，再查询 API 和数据库：

```bash
export DELIVERY_ID=<实际deliveryId>
curl -fsS "http://127.0.0.1:8080/api/v1/deliveries/$DELIVERY_ID"
curl -fsS "http://127.0.0.1:8080/api/v1/deliveries/$DELIVERY_ID/tasks"
```

```sql
SET search_path TO archive_delivery;
SELECT delivery_id,delivery_batch,delivery_date,cutoff_at,status,pipeline_version_id,
       discovery_completed_at,completed_at
FROM delivery_submit WHERE delivery_id=<deliveryId>;

SELECT task_id,entity_code,worker_group,current_node_id,execution_status,
       new_file_name,size_bytes,fence,retry_count,last_error_code
FROM delivery_task WHERE delivery_id=<deliveryId> ORDER BY task_id;

SELECT process_id,task_id,node_id,attempt,status,worker_instance_id,
       error_code,error_detail,output_locator
FROM delivery_node WHERE delivery_id=<deliveryId> ORDER BY process_id;

SELECT event_type,task_id,process_id,reason_code,message,payload
FROM delivery_event WHERE delivery_id=<deliveryId> ORDER BY event_id;
```

按日志中的 `deliveryId/taskId/processId` 检索，不要只看 PowerJob instance：

```bash
docker compose -f deploy/docker-compose.production.yml --env-file deploy/.env logs --no-color archive-server worker-1 \
  | grep -E 'deliveryId=<deliveryId>|taskId=<taskId>|processId=<processId>'
```

## 3. 磁盘不足

repair 若在中断后重试时出现清理 `.archive_repair_*` 的 FileNotFoundError，先查旧 Python 是否仍在运行，不能通过忽略异常或修改业务状态掩盖竞争。ProcessSupport 必须在中断/超时时回收进程子树，repair 必须持任务目录 `.repair.lock` 后才清理残留与封包。确认测试、发布和旧进程退出后，只通过 retry/resume 恢复原任务，再执行完整外部验收；不得改名、补 ID、删除租约或放宽上限。

先确认是容量还是 inode，并区分数据库、Docker 镜像和业务文件：

```bash
df -h / /srv /opt
df -i / /srv /opt
docker system df
du -xh --max-depth=2 /srv/maas-sftp/maasData/archive/june 2>/dev/null | sort -h | tail -30
docker run --rm -v archive_delivery_production_archive_data:/data:ro alpine:3.22 \
  sh -c 'du -xh --max-depth=3 /data 2>/dev/null | sort -h | tail -40'
```

重点目录：

- `/data/work/source-cache`：同机源包缓存。
- `/data/work/delivery-<deliveryId>/task-<taskId>`：来源副本、merge 工作目录、repair 和 OSS 回验副本。
- `/data/ftp-verify`：Worker 的 FTP 下载回验文件。
- `/srv/maas-sftp/maasData/archive/june`：最终 FTP 交付文件。

处理顺序：

1. 暂停新提交；运行中任务先等节点结束，再在节点边界暂停。不要直接删除正在使用的目录。
2. 检查是否有异常 `.tmp`、`.partial` 和失败 staging。只有确认对应 task/process 已失败且没有 RUNNING，才清理该次明确路径的半成品。
3. 生产默认在 FTP size/SHA 复核成功后清理当前任务的大体积中间副本，保留 merge/repair manifest、source-cache、FTP 回验文件和最终 OSS/FTP。只有需要延长工作副本保留期时才调整 `ARCHIVE_CLEANUP_WORK_AFTER_VERIFY`；其他旧工作副本仍需按交付单审批清理。
4. Docker 镜像清理只针对确认不用的镜像；不得自动清理数据库、archive_data 或 FTP 卷。
5. PostgreSQL 磁盘写满时优先扩容。不要删除 WAL、数据库卷或手工编辑 Flyway 状态。

排查期间不要执行宽泛的 `rm -rf /data/*`、`rm -rf /srv/.../june/*`。任何清理都必须指定已核验的 deliveryId/taskId 路径。

## 4. 常见故障

### 源 OSS 403

- 检查源 AK/SK 是否有指定前缀 List/Get 权限，确认没有使用匿名 URL 代替 SDK 凭据。
- 检查 endpoint 为 `https://oss-ap-southeast-1-internal.aliyuncs.com`，bucket/prefix 来自提交时固化的 `ossUri`。
- 下载节点配置不得重新加入 bucket/prefix；403 时核对提交 URI 与源 AK/SK 的 List/Get 权限。
- 修改受控配置后重新发布 PipelineVersion 和预检，不直接改数据库 definition。

### 来源不足或全部超限

检查主单是否 BLOCKED、`SOURCE_FILTERED` 事件和准备日志。单包超过 100 MiB 会在下载前过滤；剩余来源无法组成全部 targetCount 时会阻断，不切分文件。合并不设置最小包大小，非空小尾包正常交付。补充来源或经审批发布新上限，不能 SQL 创建任务绕过。

### 目标 OSS 403 或 SHA 冲突

403 检查目标 AK 的 PUT/HEAD/GET 权限和 Bucket/endpoint。同名不同 SHA 是保护性阻断，禁止覆盖；核对是否复用了 deliveryBatch 或修改了源数据。新内容使用新批次，旧对象保留供审计。

### FTP 登录失败或连接拒绝

内置 FTP 只在 Compose 内网监听，宿主机没有公网 21 端口是预期安全边界。仅 `COMPOSE_PROFILES=embedded-ftp` 时检查：

```bash
docker compose -f deploy/docker-compose.production.yml --env-file deploy/.env ps ftp-june
docker compose -f deploy/docker-compose.production.yml --env-file deploy/.env logs --since 1h ftp-june
```

内置模式确认实体 host=`ftp-june`、account=`june`；复用老 FTP 时检查老 FTP 服务、网络和实际账户，不要启动 ftp-june 代替排查。两种模式都必须让 Pipeline ftpCredential 与实体账户对应。密码只在受控 `.env`/Pipeline 中维护，不复制 SSH root 密码。同名不同 SHA 时不得删除远端文件强行重传。

### 任务一直 READY

检查 worker-1 至 worker-8 是否在线、实体和任务是否都是 group1、组内 RUNNING 是否达到受控配置的 ARCHIVE_MAX_RUNNING_TASKS（jun-2 的 8 核 16G 档为 8）、任务是否 PAUSED/WAITING/RETRY_WAIT。每次广播每个 Worker 只推进一个节点，需要实例数与组内上限同时匹配。不要用 SQL 改 lease_owner 或 execution_status。当前资源档和发布边界见 [jun-2-capacity.md](jun-2-capacity.md)。

### BLOCKED 后重试

先修复真实外部原因，从任务查询取得实际 fence：

```bash
curl -fsS -H 'Content-Type: application/json' \
  -d '{"expectedFence":<实际fence>,"reason":"外部依赖已恢复，重试当前任务"}' \
  http://127.0.0.1:8080/api/v1/tasks/<taskId>/retry
```

fence 不匹配或状态不允许时接受 409，重新核对事实，不删除租约。

### 暂停和继续

```bash
curl -fsS -H 'Content-Type: application/json' \
  -d '{"reason":"节点边界运维暂停"}' \
  http://127.0.0.1:8080/api/v1/deliveries/<deliveryId>/pause
```

存在 RUNNING 时等待节点结束后重试。继续使用 `/api/v1/deliveries/<deliveryId>/resume` 并明确 fromNode、taskIds 和 reason；重复 POST 交付接口会创建新的 BATCH_SUBMIT 并消费后续批次包，不能用于暂停恢复。

## 5. 迁移、备份和升级

```bash
docker compose -f deploy/docker-compose.production.yml --env-file deploy/.env \
  exec -T postgres psql -U archive -d archive_delivery -Atc \
  "SELECT version,success,installed_on FROM archive_delivery.flyway_schema_history ORDER BY installed_rank DESC LIMIT 5;"
```

- 升级前备份 PostgreSQL 和 PowerJob MySQL，并记录当前镜像和 PipelineVersion。
- 升级后核对 Flyway 已成功应用本次目标迁移。V30 分离 FTP 文件名及实体业务日序号，V31 确保同批次来源唯一。已有 V24 的任务来源关系迁入 `delivery_batch`，最终删除 `delivery_mapping` 和 `metadata_ids`。升级失败时停止交付并先排查。 [生产部署口径](deploy.md#2-数据库迁移)
- 升级先停止新提交并等待 RUNNING 节点结束，再构建启动；不得删除租约或修改历史任务 worker_group。
- 回退应用版本时保留数据库和外部文件。已发布 PipelineVersion 不可原地修改，新配置必须发布新版本。
- 三机共用一个发布包，成套校验 Java Worker 和实际挂载的 Python 脚本。 [三机滚动发布](deploy.md#6-三机-worker-滚动发布)

## 6. 外部文件和证据复核

```bash
export FTP_DIR='/srv/maas-sftp/maasData/archive/june/<deliveryDate>'
find "$FTP_DIR" -maxdepth 1 -type f -name 'batch_*.tar.gz' -print0 | sort -z | xargs -0 -r sha256sum
find "$FTP_DIR" -maxdepth 1 -type f -name '*.partial' -print
```

将 SHA 与最新成功 repair、targetUpload、ftpDownloadVerify 节点 locator 和 `docs/evidence/<deliveryBatch>/external-verification.log` 对比。证据目录只保存脱敏请求、API、日志和文件事实，不得放入 `.env` 或完整 Pipeline definition。

## 7. 安全基线

- API 8080 和 PowerJob 7700 仅绑定回环；PG 5432 为跨机访问绑定 `0.0.0.0`；FTP 仅在 Compose 内网。
- 云安全组只按实际访问方公网 IP `/32` 放通 PG，不向 `0.0.0.0/0` 开放。`ARCHIVE_PG_BIND_ADDRESS=0.0.0.0`、`POWERJOB_BIND_ADDRESS=127.0.0.1`。同机 Worker 使用 `POWERJOB_SERVER_ADDRESS=powerjob-server:7700` 发现服务，PowerJob external address 配置为 `powerjob-server`、external port 配置为 `10010` 供后续心跳和调度；external port 不能配置为管理端口 7700。
- 日志不得包含 AK/SK、FTP/数据库密码、JWT 或私钥。发现泄露先轮换 Secret，再清理受控日志。
- 禁止数据库直写 SUCCEEDED/DELIVERED、伪造节点 locator 或用 skipped 测试代替生产证据。

## jun-2 授权日期保留

北京时间每日 02:00（含）至 07:00（不含）为业务下载保护窗口。运维与交付节点均保持现有 FTP 路径及字节，允许新增和只读核验。发现同包旧暂存则等待窗口结束，按相同包锁和 size/SHA 规则恢复。已有 FTP 文件的删除、替换或移走需满足时间窗口和对应授权。更早合法日期目录的自动清理按下文提交前规则执行。Worker Java 与 FTP Python 节点配套发布，以便 DOWNLOAD_WINDOW_WAIT 正确投影为等待状态。

FTP 节点仅传输和核验本包。Alibaba 规划在北京时间 02:00（含）至 07:00（不含）标记业务下载保护，仍可建议新增波次。北京时间 02:00 前和 07:00 起，`ftpMaintenance.candidateDates` 列出早于交付日期且早于北京时间当天的合法直属日期目录。规划输出属于只读建议。2026-11-29 用户授权生产续交和标准生产入口在下一次提交前先应用该策略，跨日使用该次提交绑定的业务日期。02:00–07:00 跳过删除，允许新增和独立回验。

FTP 日期自动维护须先核对处置清单及无在途任务，使用和同机 Worker 相同的 `/data/ftp-verify/.retention` 账户锁排他，并在拿锁后复查时窗和目录。传输持共享锁，保留业务日目录和非日期目录。内置 FTP 的 `FTP_ALLOW_DATE_CLEANUP` 只控制账户的删除权限。发布时配套更新 Java Worker、Python 节点和续跑脚本，历史不可变版本继续使用原 FTP 路径。

2026-11-21 的清空 jun-2 FTP 和旧测试流水属于用户一次性授权；必须先确认无 RUNNING、备份业务流水并保存文件清单，不得推广为日常重置。6000 为 jun-2/group1 每轮分配容量，并发仍由机器资源和 Worker 配置限制。

## FTP 交付日期目录累计与配额

同一 FTP 实体按提交绑定的业务交付日期选择目录，例如交付日期 20261127 对应 `/2026-11-27/`。该日期截止时间前已受理的提交跨批次、跨交付单累计在该目录，编号和 6,000 包业务上限也按这一目录核对。归属取交付单绑定的 `deliveryDate`，实际完成和验收时间单列。经正式跨日流程改挂新业务日的任务按新绑定归属。其他日期目录的保留文件不占这一业务日的名额。续交核对该日期已交付包和在途占位，同包的暂存与已预留任务避免重复计数。

每台 FTP 的每个账户在各交付日期目录独立从 1 编号，同一个账户的同一日期目录内文件名唯一。不同 FTP 账户可以出现相同文件名，跨账户按来源和交付内容核对数据去重。

同一批次内，一个计划包只交给计划归属的 FTP，跨日继续使用同一实体。V31 候选版本会拒绝同一来源 SHA-256 重复规划；领取时核对整个包的实体与执行组，归属不一致会回滚。

上传守卫枚举该任务的实际交付日期子树，把成品、同包暂存和同日活动预留归并为包名。自适应波次合并该账户日期目录内的实物与数据库已分配包名。其他日期文件仅占用实际磁盘空间。厂商计数目录、额度和维护时窗由策略登记，未知厂商需登记后才能启用自适应波次。`maxPackagesPerRound`、组内并发和磁盘余量继续独立判断。 [上传守卫](../nodes/python/ftp_capacity.py) · [波次计算](../scripts/production-remaining.py) · [厂商策略](../nodes/python/ftp_policy.py)

## 来源渠道监控

渠道目录登记、微信群播报和趋势查询见 [ingest-channel-monitor.md](ingest-channel-monitor.md)。V29 合并来源监控事实，批次交付血缘沿用 V25 模型。监控故障不能作为空桶或交付停止的依据。


V29 公网看板通过独立 monitor-web 网关访问 `/monitor`，只代理静态资源与限定 GET 监控查询；管理 API 8080 仍绑定回环。生产明确设置 ARCHIVE_MONITOR_BIND_ADDRESS/PORT 和 ARCHIVE_INGEST_MONITOR_DASHBOARD_URL，并从外部验证页面、资源及拒绝管理/写请求。监控永久表最终仅 record/notification；旧 object/sample 不保留为表或视图。存储预估采用新加坡标准 LRS 官方价，详情与口径见监控文档。

## 空闲实体 FTP 地址修复

确认新地址指向同一 FTP 并完成只读连接核查后，使用 PUT /api/v1/delivery-entities/{vendorCode}/{entityCode}/endpoint，正文仅包含 expectedEndpointLocator 与 endpointLocator。两者为 schemaVersion/host/port/rootPath 非 Secret 定位；服务校验旧值且拒绝有未完成任务的实体。账户、密码、历史任务及机器组均不改。地址更新后重新真实预检，不能 SQL 覆写。

## 两组主机协作

生产登记入口以 PROD_PLAN_ONLY=true 完成真实预检和全量批次规划后，由 production-dual-worker.py 接管每组最多 100 包独立提交。协调器使用受控 SSH 别名；中心 API/PG 负责事实，外部验收在各自真实本地卷进行。重复启动由本机批次锁拒绝，恢复先查已有提交与收据。任何 BLOCKED、SHA 不一致、缺失验收或空间低于 30 GiB 都停止新增提交。回验副本随独立验收及时回收，来源缓存沿用低水位规则。两类回收都只复用经过日志 SHA、文件 size/SHA 与二次引用查询的本次白名单，保留最终成品。

主机 Worker 外部地址必须私网可达，容器内网地址不能直接提供给异机 TaskTracker。Worker 标签等于组名，三个通用任务分别选择准备组、广播组和跨日组；跨机扩展后先核对实际心跳和双向回报，再恢复准备。SSH 隧道的 PermitOpen 在同一行列出两个目标端口。

同一 PG 的多个 PowerJob App 共享业务事实，准备与跨日入口须跨 App 审计。app2/archive-delivery-jun-1 的 job4/6 已因重复准备耗尽磁盘通过 API 禁用，job5 保留；group3 在 verified-cache 回收恢复磁盘余量、确认0在途任务和app2全局入口禁用后按原容器恢复，FTP/OSS与未交付缓存保留。app1 tick 仅 group1/group2。异常及恢复证据见 evidence/20261125-response-dual/duplicate-preparer-incident.json，不能仅查询 app1 活跃实例就认定重复准备消失。

response-dual 的 jun 当前布局按用户纠正恢复日期直属目录，并启用其他合法日期清理；已有嵌套成品需要先停新增、核对无在途 jun FTP、逐包比对真实成功节点 size/SHA，再原子迁移和真实 FTP GET。历史节点 URI 是原交付时事实，后续位置由单独迁移审计记录，禁止改写成功状态或历史 Pipeline。

用户追加：jun、jun-2 都交付到各自日期直属目录，其他日期目录必须保留到北京时间 2026-11-26 07:00 后再清理。07:00 前发布版本 cleanupOtherDeliveryDates=false；之后通过新版本和同机共享 retention 锁执行，保留当前日期、非日期目录及 OSS 历史。

批次 46 的两台一次性清理任务 `archive-ftp-retention-20261126.timer` 在 2026-11-26 北京时间 07:00 后执行成功。北京时间 10:16:41 的复核确认两台均通过，两个一次性定时器均已退役。 [排程记录](evidence/20261125-response-dual/ftp-seven-schedule.json) · [执行回执](evidence/20261125-response-dual/ftp-seven-executed.json)

2026-11-26 本批次继续保留原始顺序装箱和 canonical 包名；运维重分配只改变未领取完整包的实体和实际组，选择机器时参考包大小，消费顺序仍按 canonical 名称。FTP 名称与账户容量按 [业务日目录累计与配额](#ftp-交付日期目录累计与配额)核对。存量更名用逐包旧/新 URI、size/SHA 和真实 FTP GET 审计接纳渠道别名，历史节点结果不改。两台包名允许相同，来源 dataId/SHA 不得重复。

新版 `archive-delivery` 的 OSS 上传启用 `useFtpFileName` 时，目标路径形如 `root/<日期>-<批次>-root/alibaba/jun/batch_0000001.tar.gz`。OSS 和本实体 FTP 使用任务分配的同一 basename，OSS 通过业务日期、厂商和实体目录隔离同序号。历史 PipelineVersion 保留原对象键算法，来源与任务内部关联仍用 canonical 包名。跨日分配新日期序号时从 targetUpload 重新执行。生产独立验收核对实际 OSS/FTP 名称和 size/SHA。

协调器重启复用已校验的历史收据，只省略旧任务大清单快照的重复拉取；终态、包数及收据 SHA 守卫保持。更新协调脚本不要求中断当前两组已接受任务，下一次受控恢复使用新版本。

response46 续交改由 jun-2 上的 `archive-response46-coordinator.service` 管理，入口见 `deploy/archive-response46-coordinator.service`；运行副本在 `/opt/archive-delivery-control/response46`，管理 API 仍为本机回环。在 `/etc/archive-delivery-control/response46.env` 设置获授权的 `PROD_OSS_URI`。本机别名 `ARCHIVE_COORDINATOR_LOCAL_HOST` 须与主机别名 `ARCHIVE_COORDINATOR_PRIMARY_HOST` 一致，扩展机使用 `ARCHIVE_COORDINATOR_EXTENSION_HOST`。默认别名为 `archive-primary` 和 `archive-extension`；本机操作不经 SSH，jun 使用专用配置与仅本机保存的专用私钥；公钥在 jun 限定来源为 jun-2 私网地址并禁用转发。通过已有可信 SSH 固定 jun 主机公钥，禁止 accept-new、agent 转发或拷贝操作者私钥。

双端持锁进程每10秒确认心跳，30秒无新确认阻止 POST，失联60秒释放本进程 OS 锁，保留文件和业务租约。systemd 仅异常重启，连接故障重启后先恢复已接受提交和真实收据；任何业务/验收/未知错误写 `full/requires-attention.json`，该标记或 `.tools/production-dual-46.drain` 存在时正常停写，重启不得绕过。授权截止和每 FTP 6000 上限保持。查看使用 `systemctl status archive-response46-coordinator.service`、`journalctl -u archive-response46-coordinator.service` 和真实 PG/FTP/收据事实，不能只凭 active 判断成功。

本地到线上的交接必须先创建本地 drain、等待已接受波次 DELIVERED 且独立验收、确认本地进程退出和双端锁释放，再同步收据日志、停用本地 LaunchAgent、启动线上服务。只拷贝审计证据，不跨组复制来源缓存或任务目录。

只读来源核验工具必须在首次访问 OSS 前显式关闭 SDK/HTTP wire 调试输出，不能使用默认 DEBUG 把鉴权或响应体写入日志。当前批次本地回收查询瞬时超时可在只读会话有界重试；主机优先复用现有 PG 客户端，持续失败仍按原守卫停新增交付。
