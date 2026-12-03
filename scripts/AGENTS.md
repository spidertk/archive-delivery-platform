# scripts 模块指南

## 有效入口

| 脚本 | 职责与边界 |
| --- | --- |
| `local-pipeline.sh` | 默认本地逻辑门禁；Maven 使用 clean test 清除已删除迁移与测试的构建残留，不访问真实 OSS/FTP，不清理业务数据 |
| `production-registry.sh` | 按 caseId/all 执行生产黄金用例；任一失败即整体失败 |
| `production-pipeline.sh` | Flyway 至少 V34 的启动门槛检查、发布 archive-batch/archive-delivery、预检、创建一次批次、一次或多次独立提交和证据采集；未声明 COMPOSE_PROFILES 的旧配置默认启用 embedded-ftp，显式空值复用外部 FTP |
| `production-history-recovery.py` | 按来源白名单推进四机历史交付，全局核对来源和原始请求，依据五项独验及实际交付目录回执结算。私有写入意图防重复 POST，复用已完成回执推进回收和恢复 |
| `production-history-shared-plan.py` | 从审阅过的镜像原料清单和 PostgreSQL 提交 SHA 差集生成单父批分片与旧单对应。正式封存检查旧运行锁、停写标记和既有受理回执，可选只上传控制清单 |
| `production-history-shared-consumer.py` | 单个已登记的历史父批按四个实体独立领取。以切换回执及整包清单绑定父批，按实际执行机磁盘、FTP 配额、验收吞吐和业务日截止调整子单。逐组保存受理意图，在目标机独验、核对实际 FTP 目录并按证据回收副本 |
| `production-history-worker.py` | 受限命令执行本机容量与日期检查、真实独验、FTP 实际成品目录核对，以及按回执回收本机工作副本。业务 SFTP 读回用于独立端口检查 |
| `production_history_receipts.py` | 验收、台账与回收共用的回执绑定，按原波区分真实业务 SFTP 回读和目标机实际目录证据 |
| `production-history-progress.py` | 按 11 月 30 日前原交付单关联逐包原料、执行计划、中心只读快照及已验回执。输出原单进度和四机包数，已受理任务按实际业务日归属，已交按成品任务去重 |
| `production-remaining.py` | 生产入口用 PROD_DELIVER_ALL=true 逐轮最多 100 包续跑，PG 只读。真实外部验收后按 size/SHA 白名单及时回收本提交的执行机 FTP 回验副本，低于 75 GiB 时才纳入已验收来源缓存。保留 manifest 与最终 OSS/FTP。显式 PROD_EVICT_VERIFIED_SOURCE_CACHE=true 只影响低水位来源缓存回收，仍保护本批次未交付来源与所有已建未完成任务引用 |
| `production_history_request_ledger.py` | 历史重交的本地来源校验库。完整下载的源文件按历史 size/SHA 再核对，流读归档原始 requestId、目录及正文哈希。私有 SQLite 按来源整包原子分类和预留，同源同证据幂等。跨来源重合按目录和正文判定，只有全部等价请求已被其他独立验收来源覆盖时才记为已覆盖 |
| `production-history-worker.py` | 历史恢复执行机的固定组 SSH 入口，按实际挂载与日期采样，查中心只读 PG 确认专项完成子单，同机独立验收，再逐包真实 SFTP 2222 GET。异机准备副本操作仅由 `june/group2` 使用冻结清单、唯一目标子单、实际归属和本机 size/SHA 验证后执行 |
| `production-history-verifier.py` | 历史恢复独立验收隔离启动器。使用执行组线上应用 JAR 和同机卷只读挂载，以严格内容模式运行 `RealExternalVerificationTest`，只转发实际验收标记 |
| `pipeline_registry.py` | 读取、校验和生成 Markdown Pipeline/黄金用例 |
| `configure-pipeline.sh` / `configure-production-pipeline.sh` | 发布不可变 PipelineVersion 并登记来源/实体；不打印 Secret |
| `bootstrap-powerjob.sh` | 初始化并启用三个通用调度，`concurrency=1`，`maxInstanceNum=0/instanceTimeLimit=0` 保持 PowerJob 基线语义；长准备期间的子实例容量提示不能单独作为故障证据 |
| `provision-production-config.py` | 按 jun-2 8 核 16G 补齐非 Secret 资源默认值及缺失随机服务密码；已有配置不覆盖 |
| `maven-test.sh` | 容器化 Maven 标准测试 |
| `resume-delivery.sh` | 按 deliveryId/fromNode/taskIds/reason 续跑 |
| `cleanup-test-worker-data.sh` | 仅测试机：无未完成任务时清理 Worker 中间数据，保留 PG、最终 OSS/FTP 和证据 |
| `production-ftp-maintenance.py` / `production-ftp-maintenance.sh` | 生产续交在实际 Alibaba FTP 执行机按本次业务日、北京时间保护窗和账户排他锁处理更早的合法直属日期目录，核对无在途任务并保存逐文件审计 |
| `observe-delivery.py` | 交付机有界只读采样 CPU、available/swap、磁盘、容器和 PG 任务事实；不读取或输出 Secret、不改变状态 |
| `sftp-download-monitor.py` | 四台业务 SFTP 逐包审计、02:00–07:00 登录和整包检查、北京日期去重的企业微信结果，以及按读取日导出 CSV |
| `archive-performance-monitor.py` | 四机性能与 PostgreSQL 队列只读采样。`--machine-inspection` 按实际挂载生成六列表，接续共享父单时合并原单已验交付和新组回执，附各组阶段及异常码，保留缺测。半小时群报与持续异常由各自回执推进 |
| `production-history-watchdog.py` | 中心每分钟核对现有历史协调器状态，异常退出后仅在核验原审批、归属、完成回执及已持久化的写入意图后启动同一 unit。人工停写和证据停写标记保留，启动动作和延期原因记录在中心 journal |

`archive-batch-jun` 用新实体 `alibaba/june-2/group1` 与 `alibaba/june/group2` 运行登记用例。日常 FTP 维护使用四个新实体编码和各自本机数据卷；扩展机只执行 `deploy/docker-compose.worker.yml`，不在本机创建 PipelineVersion 或实体关系。

## 约束

历史恢复使用已核验新桶精确原料定位与稳定计划摘要，保留原始业务日、实体、任务和目标成品对账关系。中心在标准 API 写入前持久化意图。超时或重启只认 PostgreSQL 的实际受理事实，查无匹配时暂停进一步写入。先核对现有代表波和真实交付证据，再启动每机最多一波。准备机 `june` 的工作卷与业务 SFTP 共盘，余量须涵盖其他三机的批次准备。低于 75 GiB 时逐提交复核已验收可重建源缓存和其他引用，仅精确回收该副本。业务日期目录和最终交付文件保留。

资源保护按实体等待和重试同一波，日切、额度、原料唯一性和真实验收检查点继续生效。FTP 下载窗口特殊等待必须由同一子单的当前 FTP 节点和 PG 预计重试时刻证实。等待中响应停写标记和进程信号，无需额外 Worker 查询。异常退出前保留已有注意标记，不重放未能确认的写入。

历史续跑的 Worker 资源采样和已验收源缓存回收可用同一请求做最多三次有界检查。回收每次仍核对生产终态、独验及业务回执、当前引用、文件大小和 SHA。最终独验和新增受理沿用各自的停写规则。

历史准备盘的异机提前回收与验后回收串行执行。回收命令暂时失败时保留对应本机副本和待核验状态，已受理子单继续核验实际成品，证据冲突仍按原停写规则处理。用户授权提前执行时，中心私有 `advance-delivery.json` 绑定已审计划和实际业务日，只为明确的目标开放后续未受理波。依原实体和原顺序推进，保留全局去重、单实体日上限、实时空间和截止预检。日切后可按既有写入意图和 PG 受理事实恢复在途父单。

历史恢复常驻服务启用 `--automatic-planning`。执行组先恢复已有状态，再按原排期优先级领取剩余完整波。当前组无到期波时可承接其他组更早的波，压力、磁盘、配额和时间继续逐波验证。调拨只发生在原父单与准入尚未开始时，`target-assignment.json` 先固定原清单、实际实体和业务日。同一波在中心互斥领取，受理与验收均按实际实体。进度、故障接续和准备盘回收读取同一归属和 PG 事实。

历史 BATCH_SUBMIT 的首次 POST 之前，在实际目标机调用受限 `maintain-dates` 复用标准 FTP 日期维护。北京时间 02:00–10:00 仅确认保护状态。10:00 起在初次波容量检查前，按真实业务日、账户排他锁、无未完成任务与文件身份处置合法旧目录，保存逐项审计。账户忙或短时连接失败按该实体独立等待。恢复已有子单从原子单继续。中心对 FTP 暂存保护使用 Worker 已登记的最早复查时间，分段等待结束后由节点按实际时钟复核。

历史逐单进度的 `summary.json` 是快照提交标记，包含同轮订单 JSONL 和 Markdown 的 SHA。原历史包的每个源均须绑定独验与对应交付凭证才计为完全覆盖。当前波用 `ftp-directory.json`，先前已回读波按原 `business-sftp.json` 和原 SHA 恢复。账外清理记录保留原证据与待追溯范围。报告写入中心独立的私有状态目录。

FTP 目录核对在实际交付机只读打开 `/srv/maas-sftp/maasData/archive/<实体>/<业务日>`，按 PG 终态文件核对类型、文件身份、大小、SHA 和同包 `.partial`，五项独验同时归档。避免额外 SFTP 会话和临时副本。续跑、逐单台账和回收均按原波回执类型校验。验收或回收命令的短时失败可对同单有限重试，完整回执直接复用。

四机巡检复用该快照的 `machineDelivery` 和每分钟挂载采样。北京时间 02:00 日切后等待对应日期的新快照，缺测列显示待核或待采集。在 `--preview` 下也可显式启用六列表，此时只更新巡检文件与 journal。 [巡检复核](../docs/production-operations.md#四机性能监控)

SFTP 的异机 SSH 入口绑定固定实体，接受两个时间戳、带 `details` 前缀的时间范围或精确常量 `performance`。审计只采集业务账号和本机实体成品路径，用会话来源类别区分网络、本机回验和未知来源。四台各有网络登录和整包读取才达标。07:00 告警明确区分缺记录和采集未确认。企业微信使用 `june-2` 已授权的运行时配置，日报状态与逐包明细均只有受控字段。 [部署与复核](../docs/production-operations.md#新交付机-sftp-下载监控)

历史恢复的专用中心公钥须固定到执行机 `production-history-worker.py ssh-guard <group>`。执行机需有 `postgres:16-alpine` 本地镜像，独立验证包安装于 `/opt/archive-history-recovery/independent-verifier`，使用绑定网络、只读数据卷和独立限额临时目录。先执行无网络 `remote-verify.py <group> --probe` 验证上线 JAR 和辅助脚本，再按受限 Python 安全路径检查 Worker 入口。业务 SFTP 端口单独核验复用现行 2222 的只读账密及已钉扎主机公钥。FTP 工作副本回收只认本提交最终节点的精确路径。验后来源缓存按实际执行组的两份验收收据及保守全局来源引用二次核验。专项准备机可在验收后立即回收，空间预检补清仍使用 75 GiB 水位。异机准备副本还须核对冻结源路径、唯一远端子单和实际目录身份。

第四台审计名称与实体目录为 `june-3`。更正监控实体名时，先复核当前无待发回执，短暂停定时器并持进程锁同步目标、接入时间和已有游标的键，保留对应值。异机审计与受限采集使用相同的新名称。 [更正验收](../docs/evidence/20261130-june-3-label-correction.md)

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

生产配置初始化的 `PROD_OSS_URI` 默认指向 `sg-storage-20261013-6vmlk-01`。初始化只为缺失字段补默认值，已有部署通过受控 `.env` 设置已核验的来源和 OSS 下载、上传凭据。

production-dual-worker.py 是生产登记预检、创建批次后的跨机协调器：从中心 PG 恢复每组已有单实体提交，每组最多 100 包并行推进，验收留在实际 Worker 主机，02:00 后新提交使用 20261126；失败停止两组新增提交。production-worker-verification.sh 调用同一 RealExternalVerificationTest 做五项真实检查，生成日志 SHA 收据并通过 production-remaining 白名单及时回收执行机 FTP 副本，低水位时回收已验收来源缓存。扩展机通过临时官方 PG 客户端只读复查中心事实，不部署本地数据库。仅验收日志和收据可跨机复制用于审计和回收，无共享工作目录。bootstrap 三个通用入口支持 POWERJOB_PREPARATION_WORKERS/EXECUTION_WORKERS/ROLLOVER_WORKERS，保留 concurrency=1 与 maxInstanceNum=0。

observe-delivery.py --host-only 用于仅 Worker 的扩展机，仅采集 CPU/内存/磁盘/容器资源；主库事实仍由主机采集。所有采样只读，最终验收后写 .stop 标记停止，不将资源样本当作外部交付证据。

多执行机黄金用例必须先以 PROD_PLAN_ONLY=true 经登记入口完成预检和规划，再由 production-dual-worker.py 在执行机分别做真实验收。单机收尾分支拒绝多组输入，不用主机缺失的异机 manifest 假装通过；PLAN_ONLY 明确输出验收未完成，不输出黄金交付通过。

同一业务 PG 存在多个 PowerJob App 时，必须逐 App 核对通用准备和跨日任务；只核对 app1 白名单不能证明其他 App 不会消费同一批次。2026-11-26 查明 app2/group3 旧准备重复下载至磁盘满：已通过正常 job/save 禁用 app2 的 preparation/rollover，保留其 TaskTick；group3 事故时暂停；已按真实验收收据回收本批已交付源缓存，恢复磁盘余量后按原容器恢复，未交付来源、最终 FTP/OSS 和事实均保留。app1 广播只含 group1/group2；group3 恢复前必须确认全局准备入口唯一、磁盘有余量，禁止直接重启重复准备。

跨机协调器首次每组两包试跑并完成真实验收，再扩为最多 100 包；共享环境的旧批次扩展回收开关强制关闭，本次始终保护其他未交付规划引用。

批次 46 的两台一次性 FTP 清理已在 07:00 后执行成功，定时器已退役。继续维护以 [运维手册](../docs/production-operations.md#两组主机协作)和 [执行回执](../docs/evidence/20261125-response-dual/ftp-seven-executed.json)为准。

2026-11-26 用户澄清：生产 Flyway 基线为 V30；FTP 真实检查使用实体当日累计名，不能把批次序号当渠道序号。

V34 起续跑器核对本次批次固化的来源缓存路径；迁移前批次仍从历史来源定位读取路径。回收仍受相同来源的批次引用、真实回验和低水位授权约束。

`production-history-recovery.py` 使用中心持久计划、账本及共享运行锁。明确授权立即交付一波时，`--one-current-wave JOB...` 只允许预审 Day 1 每台的下一项，按当前北京时间 02:00 切出的真实业务日受理。重试使用同一任务 ID 清单。在途占锁返回可重试状态，让 02:00 定时续跑等待正常交接。独验与实际成品凭证齐备后逐包回收工作卷临时文件。

双机协调器由单进程并发推进两组，分别持有实际主机 OS 锁；任一 SSH 锁丢失或真实验收失败停止新增 POST。每波领取前用数据库当日实体已预留任务数估算候选额度，新版上传守卫核对实际日期子树，见 [交付日期目录口径](../docs/production-operations.md#ftp-交付日期目录累计与配额)。新验收和已核实旧收据均回收对应 FTP 副本，源缓存仍受低水位和引用限制。

恢复已验收提交时仍验证中心终态、包数和真实收据/日志 SHA；不重复下载完整交付/任务大清单。仅新通过独立验收的提交记录新快照，减少大量历史波次恢复时的执行机空转。

运维只读 PG 查询统一 read-only 会话、连接超时及最多3次有界退避；主机复用现有 PostgreSQL 的 Compose exec，不启动临时客户端。扩展机临时客户端有随机独立名字，失败只回收本次只读客户端。持续失败仍停止新增消费及文件删除，业务 POST 永不自动重试。

完成波次的可重建副本 size/SHA 校验固定四线程并行，只读验证所有文件；任何一项失败则整轮不删。第二次 PG 引用复查及实际删除仍串行，审计记录 verificationThreads 和 verifyLocalCopiesSeconds，不放宽路径、收据或引用保护。

单机全量续交可由生产入口显式启用 PROD_ADAPTIVE_WAVES=true。按目标 vendorCode 选择策略。Alibaba 只计算绑定日期目录的实物和数据库预留包名，去重后按 6,000 包日限额、实际挂载、截止和近期已验收波次建议下一波。保护窗允许新增。北京时间 10:00 起，标准生产提交前按用户授权处理本次业务日之前的 FTP 日期候选并重新采样磁盘，02:00–10:00 跳过处置。wave-plan JSON 仍可只读回放候选。首次最多两包，随后单波最多 100 包。production-remaining.py --replay 只读复算记录的采样时刻、日期和厂商。

独立回验日志分别记录镜像构建、容器运行、真实验收墙钟和并发 GET 耗时总和。回收审计 cleanupSeconds 包含事实查验、复核、删除与记录时间，verifyLocalCopiesSeconds 单列本地哈希。observe-delivery.py 同时提供 --work-path 和 --ftp-path 时，记录实际文件系统和块设备 I/O 累计值，支持后续分盘对照。

双机续交协调器部署在 jun-2 的 systemd 服务，不依赖操作者电脑存活。ARCHIVE_COORDINATOR_LOCAL_HOST 只允许登记目标机，本机通过回环直接执行；异机使用受控 ARCHIVE_COORDINATOR_SSH_CONFIG，禁用代理和 agent。双端 OS 锁每10秒心跳确认，30秒未获得新确认禁止 POST、60秒失联释放持锁进程；锁文件与数据库租约不删除。连接失联可由服务重启后从真实提交与收据恢复，业务、外部验收或未知故障必须保留 requires-attention.json；存在该标记或 drain 时重启停写。迁移先 drain 本地协调器、完成并验收已接受波次、核对进程退出及双锁释放，再启动线上唯一实例。
