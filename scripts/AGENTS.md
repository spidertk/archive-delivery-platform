# scripts 模块指南

## 有效入口

| 脚本 | 职责与边界 |
| --- | --- |
| `local-pipeline.sh` | 默认本地逻辑门禁；Maven 使用 clean test 清除已删除迁移与测试的构建残留，不访问真实 OSS/FTP，不清理业务数据 |
| `production-registry.sh` | 按 caseId/all 执行生产黄金用例；任一失败即整体失败 |
| `production-pipeline.sh` | Flyway 至少 V30 的启动门槛检查、发布 archive-batch/archive-delivery、预检、创建一次批次、一次或多次独立提交和证据采集；未声明 COMPOSE_PROFILES 的旧配置默认启用 embedded-ftp，显式空值复用外部 FTP |
| `production-remaining.py` | 生产入口用 PROD_DELIVER_ALL=true 逐轮最多 100 包续跑，PG 只读。真实外部验收后按 size/SHA 白名单及时回收本提交的执行机 FTP 回验副本，低于 75 GiB 时才纳入已验收来源缓存。保留 manifest 与最终 OSS/FTP。显式 PROD_EVICT_VERIFIED_SOURCE_CACHE=true 只影响低水位来源缓存回收，仍保护本批次未交付来源与所有已建未完成任务引用 |
| `pipeline_registry.py` | 读取、校验和生成 Markdown Pipeline/黄金用例 |
| `configure-pipeline.sh` / `configure-production-pipeline.sh` | 发布不可变 PipelineVersion 并登记来源/实体；不打印 Secret |
| `bootstrap-powerjob.sh` | 初始化并启用三个通用调度，`concurrency=1`，`maxInstanceNum=0/instanceTimeLimit=0` 保持 PowerJob 基线语义；长准备期间的子实例容量提示不能单独作为故障证据 |
| `provision-production-config.py` | 按 jun-2 8 核 16G 补齐非 Secret 资源默认值及缺失随机服务密码；已有配置不覆盖 |
| `maven-test.sh` | 容器化 Maven 标准测试 |
| `resume-delivery.sh` | 按 deliveryId/fromNode/taskIds/reason 续跑 |
| `cleanup-test-worker-data.sh` | 仅测试机：无未完成任务时清理 Worker 中间数据，保留 PG、最终 OSS/FTP 和证据 |
| `production-ftp-maintenance.py` / `production-ftp-maintenance.sh` | 生产续交在实际 Alibaba FTP 执行机按本次业务日、北京时间保护窗和账户排他锁处理更早的合法直属日期目录，核对无在途任务并保存逐文件审计 |
| `observe-delivery.py` | 交付机有界只读采样 CPU、available/swap、磁盘、容器和 PG 任务事实；不读取或输出 Secret、不改变状态 |

`archive-batch-jun` 的生产登记同时校验 `alibaba/jun-2/group1` 与扩展 `alibaba/jun/group2` 容量映射（两组均为 6000）；扩展机只执行 `deploy/docker-compose.worker.yml`，不在本机创建 PipelineVersion 或实体关系。

## 约束

已规划批次可用 `PROD_USE_PUBLISHED_PIPELINES=true` 通过同一生产入口续跑；该模式复用当前运行服务和已发布版本，只检查服务健康、V29 与真实外部预检，不重建 Compose、不重新发布 Pipeline 或修改 PowerJob。BATCH_CREATE 仍通过原参数 API 核对，已有提交继续核验，禁止重复 POST 多消费包。

真实外部验收容器将 `/tmp` 放在上限 2 GiB 的私有 tmpfs，避免最多八个 100 MiB 目标 OSS 回验包反复写根盘；保留逐字节 SOURCE_GET/TARGET_GET/FTP_GET、size/SHA 和原文件比对，日志与证据仍落受控 evidence。该内存空间仅存活于验收容器，不用作 Worker 工作目录、长期缓存或最终成品；运行前核对主机可用内存，速度必须以完整验收实测判断。

1. 请求必须有连接/总超时，轮询有上限；403、对象不足、目标不一致或 BLOCKED 不得无限重试。
2. 不直接 UPDATE 状态、删除租约、伪造 SUCCEEDED/DELIVERED 或修改 source_data.artifact。
3. 不输出 `.env`、Secret、密码、JWT、私钥、完整 definition 或敏感响应。
4. 真实外部写只走生产入口和预检；禁止清目录、清库、跳过验证或 fake 成功分支。`cleanup-test-worker-data.sh` 只允许在明确授权的测试机运行，且必须无未完成任务，不得用于正式生产清理。
5. 证据保留批次创建 ID、每次提交 ID、迁移版本、外部文件、原始文件/批次包/任务数量和复核命令。
6. 生产资源默认值为组内并发 8、下载线程 16、Worker/API 堆上限 512 MiB、每 Worker 数据库连接池上限 4；扩容已有主机必须显式更新受控 `.env` 并核对实际实例数，provision 不会覆盖旧值。资源发布不能自动创建交付单或复用历史清理授权。
7. 全量续跑必须已有用户全量交付授权，并由 production-registry.sh 经过真实预检；PROD_BATCH_WAVE_SIZE 为 1..100。任何 BLOCKED、验收缺失/失败、SHA 不符或可用空间不足 30 GiB 都停止新增提交。本机批次锁防重复启动，恢复时先核对已有提交及验收日志摘要，不用重复 POST 代替 retry/resume；回收仅作用于本次已核验文件，不清空目录、不改 PG 或最终交付文件。
8. 用户于 2026-11-25 明确授权低磁盘优先清理无用缓存保障当天作业，本次批次 8 运行显式启用 PROD_EVICT_VERIFIED_SOURCE_CACHE=true。只有本次已独立验收提交的源缓存可回收；本批次未交付包及任何 READY/RUNNING/WAITING/RETRY_WAIT/PAUSED/BLOCKED 任务引用均保护。逐文件核对 size/SHA，删除前再次查询引用，审计记录显式开关、完整白名单、实际删除和跳过项；以后缺缓存按原 URI/版本/size/SHA 回退真实 OSS，不改 PG locator。未开启此开关仍保护所有未交付规划引用。

```bash
bash -n scripts/*.sh
python3 scripts/pipeline_registry.py validate
./scripts/local-pipeline.sh
```

## 日期保留验证

local-pipeline.sh 发现并运行全部 nodes/python/test_*.py，覆盖 FTP 交付日期容量、单包回验、账户锁和下载保护。2026-11-21 旧测试流水清理为一次性授权，独立验证无在途后执行。

FTP 地址修复使用 PUT /api/v1/delivery-entities/{vendorCode}/{entityCode}/endpoint，并携带当前 expectedEndpointLocator；不得通过 SQL UPDATE 实体定位。

PROD_PLAN_ONLY=true 仍经 production-registry 真实预检、创建和规划；仅输出 PRODUCTION PLAN READY，不表示交付验收通过，供按各执行机本地卷独立验收的跨机协调器使用。

登记脚本从受控环境解析黄金用例中的 FTP 地址占位符，并让独立回验复用同一目标配置。跨机协调器从受控 `PROD_OSS_URI` 核对获授权来源，只有该来源与中心批次一致才允许接管。

production-dual-worker.py 是生产登记预检、创建批次后的跨机协调器：从中心 PG 恢复每组已有单实体提交，每组最多 100 包并行推进，验收留在实际 Worker 主机，02:00 后新提交使用 20261126；失败停止两组新增提交。production-worker-verification.sh 调用同一 RealExternalVerificationTest 做五项真实检查，生成日志 SHA 收据并通过 production-remaining 白名单及时回收执行机 FTP 副本，低水位时回收已验收来源缓存。扩展机通过临时官方 PG 客户端只读复查中心事实，不部署本地数据库。仅验收日志和收据可跨机复制用于审计和回收，无共享工作目录。bootstrap 三个通用入口支持 POWERJOB_PREPARATION_WORKERS/EXECUTION_WORKERS/ROLLOVER_WORKERS，保留 concurrency=1 与 maxInstanceNum=0。

observe-delivery.py --host-only 用于仅 Worker 的扩展机，仅采集 CPU/内存/磁盘/容器资源；主库事实仍由主机采集。所有采样只读，最终验收后写 .stop 标记停止，不将资源样本当作外部交付证据。

多执行机黄金用例必须先以 PROD_PLAN_ONLY=true 经登记入口完成预检和规划，再由 production-dual-worker.py 在执行机分别做真实验收。单机收尾分支拒绝多组输入，不用主机缺失的异机 manifest 假装通过；PLAN_ONLY 明确输出验收未完成，不输出黄金交付通过。

同一业务 PG 存在多个 PowerJob App 时，必须逐 App 核对通用准备和跨日任务；只核对 app1 白名单不能证明其他 App 不会消费同一批次。2026-11-26 查明 app2/group3 旧准备重复下载至磁盘满：已通过正常 job/save 禁用 app2 的 preparation/rollover，保留其 TaskTick；group3 事故时暂停；已按真实验收收据回收本批已交付源缓存，恢复磁盘余量后按原容器恢复，未交付来源、最终 FTP/OSS 和事实均保留。app1 广播只含 group1/group2；group3 恢复前必须确认全局准备入口唯一、磁盘有余量，禁止直接重启重复准备。

跨机协调器首次每组两包试跑并完成真实验收，再扩为最多 100 包；共享环境的旧批次扩展回收开关强制关闭，本次始终保护其他未交付规划引用。

批次 46 的两台一次性 FTP 清理已在 07:00 后执行成功，定时器已退役。继续维护以 [运维手册](../docs/production-operations.md#两组主机协作)和 [执行回执](../docs/evidence/20261125-response-dual/ftp-seven-executed.json)为准。

2026-11-26 用户澄清：生产 Flyway 基线为 V30；FTP 真实检查使用实体当日累计名，不能把批次序号当渠道序号。

双机协调器由单进程并发推进两组，分别持有实际主机 OS 锁；任一 SSH 锁丢失或真实验收失败停止新增 POST。每波领取前用数据库当日实体已预留任务数估算候选额度，新版上传守卫核对实际日期子树，见 [交付日期目录口径](../docs/production-operations.md#ftp-交付日期目录累计与配额)。新验收和已核实旧收据均回收对应 FTP 副本，源缓存仍受低水位和引用限制。

恢复已验收提交时仍验证中心终态、包数和真实收据/日志 SHA；不重复下载完整交付/任务大清单。仅新通过独立验收的提交记录新快照，减少大量历史波次恢复时的执行机空转。

运维只读 PG 查询统一 read-only 会话、连接超时及最多3次有界退避；主机复用现有 PostgreSQL 的 Compose exec，不启动临时客户端。扩展机临时客户端有随机独立名字，失败只回收本次只读客户端。持续失败仍停止新增消费及文件删除，业务 POST 永不自动重试。

完成波次的可重建副本 size/SHA 校验固定四线程并行，只读验证所有文件；任何一项失败则整轮不删。第二次 PG 引用复查及实际删除仍串行，审计记录 verificationThreads 和 verifyLocalCopiesSeconds，不放宽路径、收据或引用保护。

单机全量续交可由生产入口显式启用 PROD_ADAPTIVE_WAVES=true。按目标 vendorCode 选择策略。Alibaba 只计算绑定日期目录的实物和数据库预留包名，去重后按 6,000 包日限额、实际挂载、截止和近期已验收波次建议下一波。保护窗允许新增。北京时间 02:00 前和 07:00 起，生产提交前按用户授权处理本次业务日之前的 FTP 日期候选并重新采样磁盘，02:00–07:00 跳过处置。wave-plan JSON 仍可只读回放候选。首次最多两包，随后单波最多 100 包。production-remaining.py --replay 只读复算记录的采样时刻、日期和厂商。

独立回验日志分别记录镜像构建、容器运行、真实验收墙钟和并发 GET 耗时总和。回收审计 cleanupSeconds 包含事实查验、复核、删除与记录时间，verifyLocalCopiesSeconds 单列本地哈希。observe-delivery.py 同时提供 --work-path 和 --ftp-path 时，记录实际文件系统和块设备 I/O 累计值，支持后续分盘对照。

双机续交协调器部署在 jun-2 的 systemd 服务，不依赖操作者电脑存活。ARCHIVE_COORDINATOR_LOCAL_HOST 只允许登记目标机，本机通过回环直接执行；异机使用受控 ARCHIVE_COORDINATOR_SSH_CONFIG，禁用代理和 agent。双端 OS 锁每10秒心跳确认，30秒未获得新确认禁止 POST、60秒失联释放持锁进程；锁文件与数据库租约不删除。连接失联可由服务重启后从真实提交与收据恢复，业务、外部验收或未知故障必须保留 requires-attention.json；存在该标记或 drain 时重启停写。迁移先 drain 本地协调器、完成并验收已接受波次、核对进程退出及双锁释放，再启动线上唯一实例。
