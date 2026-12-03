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

2026-12-03 用户指定 Jayden 作业在原 Codex 会话定时播报。中心 `archive-20261203-jayden-status.timer` 每分钟写入私有状态，核对旧 33 张父单和续交父单 2474 的源范围、逐包 OSS/FTP 事实、独立验收和实际目录回执，完成后封存 `completion-ready.json`。个人心跳每十分钟在发起人主会话播报规划、累计及各实体独验数、容量和实时状态，完成后发布最终汇总并停止周期播报。四机性能、历史台账与业务 SFTP 下载定时器沿用当前配置。 [本次运行证据](evidence/20261203-jayden-split/verification.md#自动完成播报)

## 新交付机 SFTP 下载监控

四台 `maas-sftp.service` 在 `2222` 使用只读业务账号 `maas_reader`。成品路径为 `/maasData/archive/<实体>/<交付日期>/`。审计服务从 chroot 内的 syslog 接收业务账号的会话和成品读取记录，用 Linux 提供的进程身份关联会话。正常关闭且读取字节数与实际文件大小一致时标记整包。短读、强制关闭及无法核对大小的非零读取也保留明细。

`june-2` 用本机与三台异机的只读采集结果汇总。专用 SSH 密钥绑定实体和中心私网来源，固定对端主机公钥。配置使用四台实际交付机，`joined` 以 Unix 秒标记各台开始采集的时刻。发送器复用中心 API 受控 `.env` 中的企业微信机器人配置。

北京时间 02:00（含）至 07:00（不含）核对四台。每台都至少有一次业务账号成功进入 SFTP 会话和一次整包读取后，首次检查即报一次成功。07:00 未齐时发一次告警，逐台列出无登录、无整包下载或采集未确认。检查频率为每半小时，07:00 单独收口。登录和读取取非回环连接的持久审计。发送状态保存在 `/var/lib/archive-sftp-monitor/daily-report.json`，HTTP 200 且企业微信 `errcode=0` 才标记当天已报。原文待确认时保留给有限重试。

下载明细全天留存于各机 `/var/lib/archive-sftp-audit/<北京时间读取日期>.jsonl`。记录含实体、成品业务日、文件名、读取时间、实际读取字节、文件大小、是否整包、关闭类型和来源类别。按读取日导出做对账时，使用实体、业务日和文件名匹配成品清单。逐次读取原样保留，重复读取仍可辨认。项目方落盘情况以对方收包清单为准。明细从本版启用时开始记录。

在 `june-2` 可预览当天窗口的四台结果和导出全天明细。发布时先停中心旧定时器并确认发送服务已退出，在四台安装新脚本及审计 unit。实际 `2222` 样包通过后，在中心安装新发送 unit 和定时器，检查预览、CSV 和下次触发时间。

```bash
systemctl list-timers archive-sftp-download-monitor.timer --no-pager
systemctl is-active archive-sftp-audit.socket
python3 /opt/archive-sftp-monitor/sftp-download-monitor.py run --preview
python3 /opt/archive-sftp-monitor/sftp-download-monitor.py details --date 2026-12-03 > sftp-downloads-2026-12-03.csv
journalctl -q -u archive-sftp-download-monitor.service --since today --no-pager -o cat
```

对单台下载漏计，核对真实 `2222` GET 的大小、SHA 与逐包明细，检查回环及未知来源记录。 [生产验收与对账](evidence/20261130-sftp-download-monitor.md)

## 四机性能监控

新中心 `june-2` 每分钟读取一次四台主机的 CPU、I/O 等待、可用内存、FTP 与工作卷容量、块设备吞吐及生产 Worker 数。采样约一秒。同盘容量及 I/O 计算一次，生产 Worker 通过固定项目与服务标签识别，验收临时容器单列。中心用固定只读 SQL 合并各组当前任务数。原始样本进入中心 service journal，I/O 等待只作为趋势信号。 [Linux CPU 计数器](https://docs.kernel.org/filesystems/proc.html) · [Linux 块设备计数器](https://docs.kernel.org/block/stat.html)

连续三轮 CPU ≥95%、I/O 等待 ≥25%、可用内存 ≤10%、目标盘低于 30 GiB、Worker 低于基线、任务 `BLOCKED`、有 `READY` 而无 `RUNNING` 或采集故障时发送一条新增异常汇总。同类异常在连续三轮恢复正常后才可再次触发。Worker 基线按 `june/june-1/june-2/june-3` 分别为 `8/4/8/4`，经预检的调容可在现有中心 `coordinator.json` 中设置 `performance_expected_workers`。企业微信确认后清除待发送原文，保留失败待重试消息。

本次历史补传可在北京时间整点、半点使用同一采样和现有企业微信群机器人播报。进度来自中心 `/var/lib/archive-history-progress/summary.json`，须与生产放行计划匹配。原历史包所有相关原料均绑定独立验收及实物证据才计入已覆盖量。群消息同时按中心受控完成回执汇总最近 30 分钟的新成品包数、十进制 GB 和四机明细。性能比较用实际验收的新成品吞吐。机器采样、中心队列、进度台账或完成回执不可用时，分别在消息中标明。接收成功后按半小时去重，失败时保留原文待重试。受理暂停时继续播报真实状态，计划内全部原历史包验收后发最后一条。性能异常和 SFTP 登录下载各自有独立通知。

半小时群报从中心最近 30 分钟日志配对主机资源与队列数据，一分钟只采用一次。只有 Worker 在预期槽位满载且仍有待领任务，有至少 5 次采样同时满足 CPU ≤75%、I/O 等待 ≤10%、各盘忙 ≤75%、可用内存 ≥4 GiB 和盘余 ≥30 GiB，且占这类带载样本的至少 80%，才提示可试加 1 槽。窗口内的反复资源压力和待领无执行优先提示。空闲、缺少有效样本和任务等待均单独标注。试验收益继续以同机同规模的多轮完整验收吞吐衡量。

部署时在四机将 `scripts/archive-performance-monitor.py` 与更新后的 `scripts/sftp-download-monitor.py` 安装到既有 `/opt/archive-sftp-monitor/`，先放性能脚本，再原子替换 SFTP 采集脚本。使用 root 所有、可读不可由非 root 写入的文件。各机先运行 `python3 /opt/archive-sftp-monitor/archive-performance-monitor.py sample --entity 对应实体`。保留原 `authorized_keys` 受限入口，通过中心预览复核四个主机样本和 PG 计数，再按既有 SFTP 只读预览复核登录、下载采集。仅在中心安装下列一对 unit，并在样本核验通过后启用定时器。

```bash
python3 /opt/archive-sftp-monitor/archive-performance-monitor.py run --preview
python3 /opt/archive-sftp-monitor/archive-performance-monitor.py run --report-now --preview
python3 /opt/archive-sftp-monitor/sftp-download-monitor.py run --preview
systemd-analyze verify /etc/systemd/system/archive-performance-monitor.service /etc/systemd/system/archive-performance-monitor.timer
systemctl daemon-reload
systemctl enable --now archive-performance-monitor.timer
systemctl list-timers archive-performance-monitor.timer --no-pager
journalctl -u archive-performance-monitor.service -n 20 --no-pager -o cat
```

首次播报可在中心执行 `systemctl start archive-performance-monitor.service`，或用 `run --report-now` 发当前时段的进度。用日志中的 `History progress WeCom notification acknowledged` 核对群回执。性能监控回退时停止并禁用自己的定时器，保留回执状态和原有 SFTP 下载监控。四机指标通过预览复核属于只读采样验证，持续异常的企业微信回执独立核对。

用户要求暂停群播报时，由中心 systemd 覆盖性能服务的 `ExecStart`，保留 `--machine-inspection` 并追加 `--preview`。性能定时器继续采样并记入 journal。回执游标留在原状态文件，恢复播报按同一时段去重。

四机巡检每分钟在中心 `/var/lib/archive-performance-monitor/machine-inspection.md` 更新机器、全期规划、今日计划、今日已交、磁盘容量、可用空间六列。全期规划来自获准冻结清单。今日计划按北京时间 02:00 切换业务日，已建子单使用实际任务业务日，未建任务的到期波按审批清单计包，前日积压和当前已受理的提前波纳入计算，受单机 6,000 包上限约束。今日已交按当日 PG 成功任务、独立验收和该波实物回执三方一致的成品任务计数。同一个成品的多个原料只计一包。

进度由 `archive-history-progress.timer` 约五分钟核对一次，实际磁盘容量和空间来自本轮 FTP 与 Worker 的挂载读数，分盘则分别列示。日切等待新台账时当日字段显示待核。资源或队列异常以及停写状态列在表下。可用下列命令区分当前表、数据更新时间和自动接续状态。

```bash
cat /var/lib/archive-performance-monitor/machine-inspection.md
systemctl list-timers archive-performance-monitor.timer archive-history-progress.timer archive-history-watchdog.timer
journalctl -u archive-history-watchdog.service --since '10 minutes ago' --no-pager -o cat
```

历史协调器的异常退出由 `archive-history-watchdog.timer` 每分钟在中心检查，与性能采样错开。状态失败或主机启动后尚未运行时，从原审批、PG、业务验收回执和待确认写入意图完成只读预检，取得且释放原运行锁后启动同一个协调服务。用 `journalctl -u archive-history-watchdog.service` 核对运行、启动请求或待处置状态。主动停写沿用 `DRAIN`，业务证据有冲突沿用 `requires-attention.json`。资源保护等待仍由协调器分实体每 45 秒复查。中心关键交付容器和四台 Worker 的故障自启由 Docker 的 `unless-stopped` 策略负责。

## 授权后的全量批次续跑

同一批次的试跑独立外部核验通过后，可通过同一生产入口继续消费全部剩余包；真实预检仍必跑，已有提交先检查/核验，不重复 POST。`PROD_DELIVER_ALL=true` 启用此行为，`PROD_BATCH_WAVE_SIZE=100` 限制每轮最多 100 个包，最后的小尾批按实际剩余数提交。每轮内部保持实际 Worker 组的并发配置。

```bash
PROD_REUSE_SERVICES=true PROD_DELIVER_ALL=true PROD_BATCH_WAVE_SIZE=100 \
PROD_DELIVERY_BATCH=<原批次号> PROD_DELIVERY_DATE=<原业务日期> \
PROD_TARGET_COUNT=2 PROD_SUBMISSION_COUNT=1 PROD_OSS_URI='<原OSS URI>' \
./scripts/production-registry.sh archive-batch-jun
```

每个提交达到 DELIVERED 并通过 SOURCE_GET、TARGET_GET、FTP_GET、SIZE_SHA、NO_PARTIAL 独立验收后，及时回收对应执行机 Docker 工作卷 `ftp-verify` 下的下载副本。来源缓存的回收门槛仍为可用空间低于 75 GiB。默认保护所有未交付规划引用；取得用户低磁盘清理授权后，可用 `PROD_EVICT_VERIFIED_SOURCE_CACHE=true` 忽略其他批次未消费的规划引用，本批次未交付包和所有已建未完成任务引用继续受保护。删除前逐文件核对 size/SHA 并二次查引用，保存原验收日志摘要、白名单、删除与跳过审计。缺缓存时按原 URI、版本、size/SHA 从 OSS 重新下载。执行范围为当前 Docker 数据卷的精确路径，manifest、最终 OSS/FTP、数据库事实和租约继续保留。BLOCKED、缺失收据、SHA 不符、回收后空间仍不足 30 GiB 或跨组包会停止新增提交。2026-11-25 的额外回收授权只覆盖 jun-2 批次 8。

历史恢复每包完成五项独立验收后，目标机直接从实际 FTP 成品目录核对文件类型、大小、SHA 和同包 `.partial`。目录验收回执写入 `ftp-directory.json`，原有业务 SFTP 证据按原文件与 SHA 接续。逐包通过后立即回收对应工作卷临时副本。北京时间 02:00–10:00 业务下载窗口内，所有其他日期目录和已有业务 FTP/SFTP 文件受保护。工作卷回收按终态、引用、size 与 SHA 确定白名单，允许在该时间段执行。

原逐波历史补传由 `june` 集中建批。目标是另外三台时，唯一目标子单受理后，用 V34 本批冻结的定位、PG 归属、最新引用及本机 size/SHA 回收 `june` 上的准备副本。`june` 的执行来源待独验和实际成品核验完成后回收。启动时同样核验并补清以前的已验收副本，旧零字节回执另存审计。75 GiB 水位用于空间预检时追加回收。日成品容量按实际验收字节计量，并叠加 02:00–10:00 的前一业务日留存。 [四机实测与 2 TB 容量核算](evidence/20261130-history-redelivery-plan/四机续跑调度与清理核验.md#集中建批与日交付-2-tb-核算)

历史恢复按实体持有当前未完成波次。CPU、磁盘或余量触发保护时，只暂停受影响的实体并每 45 秒复查，可用后从同一波的权威检查点接续。当天额度和日切截止按北京时间等至下个允许窗口。其他实体继续独立作业，已受理任务保留原组和记录。运行日志 `HOST_SAFE_HOLD` 给出实体、原因及复查时间，异常数据或不明确的写入仍按既有停写门槛处理。

FTP 下载窗口内，同一已受理子单的全部未完成任务均须在当前 FTP 回验节点处于 `DOWNLOAD_WINDOW_WAIT`，且 PG 登记的下次重试在北京时间 10:00 的保护截止范围内，本实体才按最早登记重试时刻复查。其余实体继续执行。恢复后以原父批、原子单和原回执接续。普通等待继续用 45 分钟期限，真实失败执行停写处理。

历史恢复按北京时间 02:00 日切。02:00 前使用上一自然日，跨过 02:00 后使用当天。恢复计划的起始业务日是调度下界。新清单发布、父批创建和交付提交前各按当前时刻复核业务日。本次续交由中心定时器在 2026-12-01 02:00 启动，接纳提前完成且验收通过的 12 月 1 日八包，并依源 SHA 和请求 ID 避免重提。

用户授权以当日可用磁盘提前交付时，使用中心私有 `advance-delivery.json` 绑定计划摘要、实际业务日和指定实体。协调器从这些实体顺序领取尚未受理的原清单波次，并逐波复核真实空间、包额和业务日期。授权到期后按原计划接新单，已受理父单按 PG 事实和写入意图恢复。生产日期维护仍使用既有按日期和账户锁的运维入口。

历史补传常驻服务启用自动调拨后，空闲组先接续已绑定波，再考虑更早的未受理完整波。同一天优先本组原分配，其他空闲组可以承接更早业务日的积压。实时容量预检通过后先持久化 `target-assignment.json`，原波 ID、原料 SHA、文件顺序和包装边界贯穿接单、验收及重启恢复。实际生产归属同时写入正常的批次重分配、提交与任务记录，独立验收和 SFTP 从实际目标机执行。每个实体逐波复查空间、压力、6,000 包日上限与截止时间。

每笔新的历史子单提交前，目标机按当前实际业务日调用标准维护。02:00–10:00 返回保护状态，10:00 起由目标机在账户排他锁内清理合法的更早直属日期目录，逐文件复查库存身份与时间并保存审计。当前业务日和已有子单进入各自的正常交付和恢复流程。维护待确认时，协调器保留该组的等待和重试记录，其他组继续推进。

中心校验历史恢复清单时，每实体最多同时执行两个真实 OSS 条件 GET。完整 SHA、原始请求及正文校验完后按计划原顺序登记唯一性台账。日志 `RAW_SOURCE_ADMISSION_TIMING` 分开统计新读取和已有回执，排障时可用 `--source-check-parallelism 1` 降回单路。核算吞吐时区分原料读取、流水线终态以及包含独验和回收的完整波次用时。

用户单独授权立即跑一波时，`--one-current-wave JOB...` 使用已审核的下一组任务及当前业务日，四台各最多一个任务。手动波与定时服务共用中心状态和锁。重复调用同一组任务只复核已有受理和回执。近截止 15 分钟按容量与时窗护栏暂停新受理；已在途仍由原任务处理。 [手动一波原交付单](evidence/20261130-history-redelivery-plan/11月30日手动一波原交付单清单.md)

### 普通新来源流式建批

大批量新 OSS 来源可用一张父单规划。普通前缀可在已发布的 `archive-batch` Pipeline 配置 `sourceMaterialization=STREAM_VERIFY`。有精确对象范围时，使用同桶的 `.archive-sources.json`，写入 `schemaVersion: 2`、`sourcePrefix` 和按装箱顺序排列的 `sources`。每个对象仅提供 `objectKey`、`sizeBytes` 和 `etag`。清单上限 8 MiB，键必须位于该前缀内且互不重复。

中心通过标准创建批次接口受理。准备 Worker 按固定并行度对冻结的 ETag 执行条件 GET，读完每个对象并核对大小、计算 SHA-256。完整来源核验后，按原规则顺序装箱并登记每包归属。V34 的定位保存真实 URI、版本和 SHA 关联。各执行组按实际磁盘及本业务日 FTP 配额提交子单，领取已归属的完整包并在执行时从 OSS 下载。验收仍按实际目标机执行五项外验和目录复核。

从分段生产作业切换时，先让旧入口停在最后一张完整且独验通过的父单。用旧父单的冻结位置、来源大小和 ETag 与原始对象清单做差集，核对既有独验回执，再仅对剩余对象创建新父单。新父单规划完成后回查是否有真实来源 SHA 已被旧子单领取，逐组试交付后再启用批量。

### SHA 对账单父批

`june-2` 复用已审阅的镜像来源 SHA、大小和 OSS 位置，与指定提交时间之后的现网占用做差集。旧补传停写并释放控制锁、已受理子单分别独验结束后，封存一张父单的索引与分片。V35 的镜像入口只读控制对象，引用已有来源归档并保留整包、实体组及本批镜像定位。

四组在各自实际盘和当日 FTP 额度内提交子单，组内续跑优先对账已受理意图并继续验收。首组试跑各两包，按三十 GiB 预留、六千包上限及截止预算自动计算后续批量。实际成品和五项独验完整后回收工作副本。每组的状态、交付量和异常原因写入受控工作目录，检查用 `journalctl -u archive-history-shared.service`。生产发布、回滚与日期保护均沿用现有授权和预检。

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

- 2026-11-30 新中心 `june-2` 私网为 `172.19.119.132`。API 8080、PG 5432、PowerJob 7700/10010、来源看板 8090 均在中心回环监听。异机 Worker 通过各自专用 SSH 账号和绑定源地址的公钥，转发中心回环的 5432、7700、10010。Worker 通告使用对应新机实际私网地址和实例端口。 [新中心切换与核验](evidence/20261130-new-center-cutover.md)
- 同机 Worker 从 Compose 内网 `powerjob-server:7700` 发现调度，通过 10010 接收和回报。异机 FTP 21 在对应本机用受控账户访问，中心 `ftp-june:21` 仍在 Compose 内网。业务下载 SFTP 使用各实体的 2222。
- 日志不得包含 AK/SK、FTP/数据库密码、JWT 或私钥。发现泄露先轮换 Secret，再清理受控日志。
- 禁止数据库直写 SUCCEEDED/DELIVERED、伪造节点 locator 或用 skipped 测试代替生产证据。

## jun-2 授权日期保留

北京时间每日 02:00（含）至 10:00（不含）为业务下载保护窗口。运维与交付节点均保持现有 FTP 路径及字节，允许新增和只读核验。发现同包旧暂存则等待窗口结束，按相同包锁和 size/SHA 规则恢复。已有 FTP 文件的删除、替换或移走需满足时间窗口和对应授权。现网 Worker 的单次等待最多五小时，中心可按已登记的较早时间复查，Python 节点在每次重试时按实际时钟重新判定保护窗口。

FTP 节点仅传输和核验本包。Alibaba 规划在北京时间 02:00–10:00 标记业务下载保护，仍可建议新增波次。北京时间 10:00 起，标准生产续交和提交前维护处理早于交付日期且早于北京时间当天的合法直属日期目录。跨日使用本次提交绑定的业务日期。生产 Worker 和提交前维护共用挂载的 `ftp_policy.py`，业务日仍在 02:00 切换。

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
