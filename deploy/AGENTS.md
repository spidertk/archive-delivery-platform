# deploy 模块指南

## 职责

维护生产 Compose、镜像、PowerJob MySQL 初始化、受控配置模板和 Markdown Pipeline 注册。

## 基线

- `pipelines/archive-batch-jun.md` 定义 OSS 下载、包大小和实体 Worker 容量。新任务使用 `june/group2`、`june-1/group3`、`june-2/group1`、`june-3/group4`。`archive-delivery-jun.md` 定义交付 DAG，目标实体由提交 targets 选择。
- `pipeline.production.json`、`golden-case.json` 由注册脚本生成，权限 600，不提交、不进入镜像。
- `docker-compose.production.yml` 默认启动 PG、MySQL、PowerJob、archive-server 和 8 个 group1 Worker；Worker 共用 `ARCHIVE_WORKER_IMAGE`（默认 `archive-delivery-worker:production`），只构建一份相同镜像。`ftp-june` 仅在 `COMPOSE_PROFILES=embedded-ftp` 时启动且只开放 Compose 内网，虚拟账户由 `PROD_ENTITY_1_ACCOUNT` 注入。复用已有外部 FTP 时显式设置 `COMPOSE_PROFILES=`，不得安装重复 FTP。
- 生产入口核验 Flyway 至少成功应用 V30。发布 V31 的批次来源唯一约束时需预检历史重复并确认目标迁移成功。已有三机成套发布 Java、Python 和波次脚本。 [数据库迁移](../docs/deploy.md#2-数据库迁移) · [三机滚动发布](../docs/deploy.md#6-三机-worker-滚动发布)
- `.env` 和 Secret 由管理员离线维护，不进入 MD、日志或证据。
- 独立 Worker Compose 的 `ARCHIVE_WORKER_DB_POOL_MIN_IDLE` 默认为该实例池上限。连接预算紧张时可按单组设为 0，池上限与执行槽独立配置。变更前检查实际组内租约和父批准备，逐实例核对同一镜像、工作卷、运行参数及中心连接实测。

## 约束

1. 一个 worker_group 只对应一台服务器的本地 archive_data；跨机不共享工作目录。Compose 各 Worker 必须继承公共 worker-environment 锚点，保留 ARCHIVE_CLEANUP_WORK_AFTER_VERIFY 等必需项；交付后须核对节点 workCopyCleaned=true，防止中间副本无限增长。
2. 配置集中进 PipelineVersion；实体机器映射只在 archive-batch assignment.entityWorkers。
3. FTP 使用 `.partial`、SHA 和原子 rename；禁止清空历史或同名不同 SHA 覆盖。
4. 生产顺序：数据库与 PowerJob → server/Worker/FTP → bootstrap → 发布两个 Pipeline → 真实预检 → 创建批次 → 独立提交与交付。
5. 只有生产预检通过才提交，fake/skipped 不算通过；禁止 `down -v`、reset 或清目录。
6. 只有 PG 为跨机访问绑定 `0.0.0.0`，云安全组按实际访问方公网 IP `/32` 放通 5432。PowerJob 管理/发现端口 7700 仅绑定 `127.0.0.1`，同机 Worker 从 `powerjob-server:7700` 发现服务，再使用 Compose 内网 `powerjob-server:10010` 调度；不得对 `0.0.0.0/0` 开放。

```bash
bash -n scripts/*.sh
python3 scripts/pipeline_registry.py validate
docker compose -f deploy/docker-compose.production.yml --env-file deploy/env.production.example config --quiet
```

## jun-2 容量与资源

archive-batch 的 jun-2/group1 每轮 maxPackagesPerRound=6000，属于分配容量而非并发。生产模板按 jun-2 的 8 核 16G 配置：8 个同机 Worker 共享 ARCHIVE_MAX_RUNNING_TASKS=8，批次下载线程为 16；每次广播每个 Worker 只推进一个节点，不能只增大组内上限而保留四个实例。各 Worker 和 API JVM 默认 -Xms128m -Xmx512m，可通过 ARCHIVE_WORKER_JAVA_OPTIONS/ARCHIVE_SERVER_JAVA_OPTIONS 配置。小内存机器必须另行降低实例数、并发和堆上限。Worker environment 统一继承白名单，保留租约、成功后清理和共享 archive_data/FTP 账户锁。FTP_ALLOW_DATE_CLEANUP 是 FTP 账号权限开关，独立维护仍需另行授权。

生产 Dockerfile 使用标准分层 Maven 依赖缓存，兼容交付机 classic builder，不依赖 BuildKit RUN --mount。API 镜像将前端产物复制进 src/main/resources/static 随 jar 发布，验收检查根路径和静态资源。

8 个 Worker 的 ARCHIVE_WORKER_DB_POOL_SIZE 默认为 4，通过 Spring Hikari 环境变量注入；Worker 合计最多 32 个 PG 连接，为 API、独立验收和运维保留额度，禁止八个实例沿用每池 10 连接耗尽 PG 默认 100 连接。

## 渠道监控配置

2026-11-30 新中心 `june-2` 的 PG 5432、PowerJob 7700/10010、API 8080、看板 8090 均在回环监听。异机 Worker 通过独立专用密钥从各自私网源定向转发中心的 PG 和 PowerJob 回环端口。Worker 通告和回调使用对应新机私网地址。 [切换证据](../docs/evidence/20261130-new-center-cutover.md)

Compose 中只有 archive-server 注入 ARCHIVE_INGEST_MONITOR_*，Worker 不接收 webhook。dashboard-url 必须是明确配置的 http(s) /monitor 页面，无查询参数。monitor-web 使用 monitor.nginx.conf，只代理 /monitor、assets 和限定 GET 监控路径；完整 API 8080 继续绑定回环。网关默认回环 8090，需公网查看时显式设置 ARCHIVE_MONITOR_BIND_ADDRESS/PORT；不开放交付写接口或 Pipeline 配置。

交付汇总通知使用同一受控 webhook，调用入口为 archive-server 的回环管理 API。发布前核验 Flyway V32，生产群试发按用户明确指定日期和发送授权执行。

四台 `archive-sftp-audit.service` 在各自的私有状态目录保存全天的逐包明细。`archive-sftp-download-monitor.service` 和 `.timer` 只部署在 `june-2`，北京时间 02:00–06:30 每半小时检查，07:00 收口。异机使用固定主机公钥、限定中心私网来源的专用公钥和只读采集命令。发布时暂停中心 SFTP 定时器，先在四台更新脚本与审计服务并复核真实 `2222` GET，再在中心验证四机预览与 CSV，最后启用新日程。企业微信凭据继续由中心 API 的受控配置提供。 [复核命令](../docs/production-operations.md#新交付机-sftp-下载监控)

性能采样和群通知使用 `archive-performance-monitor.service` 和 `.timer`，只在 `june-2` 启用。采集脚本与既有 SFTP 采集器并存于四台机器，复用受限公钥和中心群机器人。中心每半小时用已放行计划、只读进度和本服务最近 30 分钟的样本播报历史恢复、验收吞吐、四机状态和调优余量。企业微信回执独立于异常和 SFTP 通知。中心 PostgreSQL 仅作固定只读队列查询。 [上线和回退](../docs/production-operations.md#四机性能监控)

中心 `archive-history-progress.timer` 每五分钟发布四机当日包数，性能采样 unit 的 `--machine-inspection` 每分钟刷新六列巡检表。性能群播报暂停时，在中心 ExecStart 覆盖项同时保留 `--machine-inspection` 和 `--preview`，进度、磁盘与异常仍在服务器私有状态目录和 journal 中更新。

`47.237.97.62` 的交付实体和 SFTP 审计标识使用 `june-3`，实体 ID 4 对应 `group4`。2026-12-01 现网为四个同机 Worker，组内并发四，单实例连接池二。现有 PowerJob App 技术键和容器卷继续供该组使用，固定任务广播的私网回调为 27777–27780，扩缩容须同步回调选择器与监控基线。 [更正验收](../docs/evidence/20261130-june-3-label-correction.md)

/monitor 转发独立 monitor.html，不转发完整管理台入口；开启 JS/CSS/JSON gzip，降低手机首屏下载量。页面 no-store，静态资源使用内容哈希。访问日志只记录 URI 路径，不保存企业微信附加的确认查询参数。

V29 合并快照和采样，最终仅两张表；旧 object 迁入 record 后删除，不保留旧表/视图。发布前备份来源/监控和镜像、配置，确认真实 LIST 成功且无在途交付，仅重建 API 和只读网关。V26→V28 已发布迁移不改写。存储预估价随源码注明官方链接、核对日期和地域，不复制云账号凭据或下载计价。

V33 获授权并部署后，启用监控的 archive-server 在各轮扫描和播报后分批归并和清理超过 24 小时的 `SAMPLE`。发布预检应保存过期行数、各来源累计和趋势边界，并备份待裁剪的观察事实。 [采样保留](../docs/ingest-channel-monitor.md#采样保留) · [jun-2 发布与首次归并](../docs/evidence/20261128-ingest-sample-retention-v33.json)

## jun / group2 8 核 16G

两组黄金用例通过受控 `deploy/.env` 的 `PROD_ENTITY_2_HOST` 解析第二组 FTP 地址。线上协调器从 `/etc/archive-delivery-control/response46.env` 读取获授权的 `PROD_OSS_URI` 和主机别名配置，仓库仅保留 systemd 模板。

扩展机 Compose 为 worker-4 至 worker-11，固定端口 27777..27784，共用本机 deploy_archive_data 和同一应用镜像；每组总并发 8、每 JVM heap 512 MiB、PG 池 4、下载线程 16，租约 900 秒，成功后清理工作副本。重启后自动恢复 Worker，仍须独立检查 PowerJob 心跳与主库到八个端口的可达性。只启动 Worker，不创建 API、数据库或 FTP；CPU/内存已扩容不代表磁盘就绪。

本次 response-only 配置经用户授权，group1 每轮 100、group2 每轮 6000，jun 主力；黄金用例两个实体各 50，总计 100。FTP 新版本按日期/批次隔离，关闭日期清理，避免 25 日既有批次同名冲突。group2 的 PowerJob 通告使用受控配置中的可达私网地址，容器 extra_hosts 指向同机 SSH 隧道。

主机 group1 每个 Worker 映射独立私网 27801..27808 到容器 27777，网络系统参数从 ARCHIVE_WORKER_N_NETWORK_OPTIONS 继承；默认端口仍仅回环绑定。group2 使用 27777..27784。所有 Worker 标签等于组名，泛广播使用标签而非超出 PowerJob 255 字符列上限的十六地址列表。SSH PermitOpen 必须在同一指令列出 7700 和 10010，多条同名指令只生效首条。

2026-11-26 用户纠正 jun 的 FTP 布局：交付直属 {deliveryDate}，启用 cleanupOtherDeliveryDates；只删除专属根下其他合法日期目录，非日期目录及 OSS 历史保留。通过新不可变版本生效，已完成旧路径成品仅按真实节点 size/SHA 白名单迁移并 FTP GET 复核，旧/新 URI 审计保留；不 SQL 改历史节点或覆盖同名不同 SHA。

用户追加：jun、jun-2 都交付到各自日期直属目录，其他日期目录必须保留到北京时间 2026-11-26 07:00 后再清理。07:00 前发布版本 cleanupOtherDeliveryDates=false；之后通过新版本和同机共享 retention 锁执行，保留当前日期、非日期目录及 OSS 历史。

本次一次性机器 timer 为 archive-ftp-retention-20261126.timer，显式 Asia/Shanghai 07:00:05，Persistent catch-up 仍受当天/07:00 门禁。两机只执行自身 FTP 根，使用 Worker UID10001 共享 retention 锁；发布、清理结果必须真实复核，待完成后关闭一次性 timer，证据保留。

FTP 目录维护由 Alibaba 波次策略和标准提交前维护负责。北京时间 10:00 起按实际业务日处理旧日期。现网 Worker 与宿主维护使用同一挂载的 Python 策略，中心续跑在 02:00–10:00 识别同包保护的分段重试。历史不可变版本继续使用原目录模板。

2026-11-26 用户澄清：FTP 包名按各实体当天跨批次累计，两台编号独立；来源装箱顺序保持。时窗与 6,000 包日期目录口径见 [FTP 容量口径](../docs/production-operations.md#ftp-交付日期目录累计与配额)。

`archive-delivery-jun.md` 的新版 OSS 上传开启 useFtpFileName，目录含 `{deliveryDate}` 并以 `{providerCode}/{entityCode}` 隔离。OSS 与 FTP 成品沿用同一任务的日序号名。发布以新的不可变 PipelineVersion 生效，跨日从 targetUpload 重新生成路径，黄金用例复核对外同名与真实 size/SHA。

2026-11-30 新桶为 `sg-storage-20261013-6vmlk-01`。两组黄金用例从该桶 `internal/` 下的已核验路径取源，`archive-delivery` 将成品写入该桶的实体日期路径。线上凭据通过受控配置注入两个下载节点和上传节点。切换发布沿用现行版本的业务分配，历史提交继续引用原版本。

archive-response46-coordinator.service 为本批次在线续交服务模板，运行在 jun-2，启动目录 /opt/archive-delivery-control/response46。仅复制协调脚本和脱敏真实收据，不复制业务工作目录。受控 SSH 私钥仅在本机 /etc/archive-delivery-control，jun 的对应公钥 restrict 且 from 限定 jun-2 私网 IP；主机公钥通过既有可信连接固定，StrictHostKeyChecking=yes。不得复制操作者私钥、使用 agent 或开放管理端口。systemd 异常重启先服从脚本的 attention/drain 停写保护；正常完成、暂停或授权窗口结束不应自动续新日期。

2026-12-01 的 `archive-history-recovery.service` 模板单独绑定此次已审阅的历史恢复清单、门槛文件与持久状态。安装在新 `june-2`，其余三机使用仅接受本组历史恢复命令的专用 SSH 公钥。服务进入大波前只读接纳四组代表波，核对逐包五项独验及业务 SFTP 回执。启动时已有 `DRAIN` 或 `requires-attention.json` 则保持停写。低空间、未到业务日和待验条件仅从权威事实重检，日期目录始终保留。

`archive-history-shared.service` 从实体组定额消费同一个 SHA 对账父单。安装在 `june-2`，绑定受控发布记录、包血缘和原调度运行锁。运行门槛为 V35、父单完整封存、四组实际运行镜像一致和原调度完全排空。首次每组两包真实校验，通过后按本机空间、FTP 当日及截止余量续交。

`archive-history-watchdog.service` 和 `.timer` 只在新 `june-2` 运行，独立于每分钟的性能采样。核对计划、运行锁、完成回执和所有在途写入意图后，只启动同一个历史协调器。生产 Compose 的八个 Worker、API、数据库、PowerJob 和内置 FTP 使用 `unless-stopped`，与各执行机的 Worker 崩溃恢复策略一致。在线同步只更新容器重启策略，核对容器 ID 和启动时间。

历史自动调拨与提交前维护上线时，先更新四台固定组 `production-history-worker.py` 和标准 `production-ftp-maintenance.py`，核对实际 FTP 账户锁。再从旧协调器 drain 并核对 PG 与已有回执，更新中心恢复、周期进度、恢复检查和 `--automatic-planning` 服务入口。启用后以首个真实调拨子单复核实际实体、完整来源及 SFTP 回读。

FTP 目录验收与回收共用的 `production_history_receipts.py` 随 Worker 同目录安装。中心台账及续跑按同一回执绑定格式发布。四机以实际成品做只读预检，再接续已受理原单，首波核对目录证明、五项真实验收、设备端回收和逐单台账。

`archive-history-progress.service` 和 `.timer` 独立运行在中心。每五分钟用 PG 只读事务读取当次执行数据并合并独验回执，刷新 `/var/lib/archive-history-progress`。安装配套 Python 脚本至 `/opt/archive-history-recovery`，将原始逐单、逐包、两份重跑原料和四号机分配清单装入独立 `progress-input`。现有恢复方案与受理意图只读。可选人工 OSS 入口为 `manual-oss.jsonl`，每行提供 `originalDeliveryId` 和 `oss_uri`。先运行一次 service 验证快照，再启用 timer。报告状态位置和访问权限不依赖交付 API。
