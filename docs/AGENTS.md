# docs 模块指南

## 当前文档

生产原始证据和机器专用配置保存在受控工作区。下述证据索引也包括工作区中的记录。

- `pipeline-maintenance.md`：AI 维护、Markdown 黄金用例、本地无外部验证、CI 审批和新增 Pipeline review。
- `production-jun-runbook.md`：生产 Compose、alibaba/jun 历史自动流水线示例和证据清单；当前 jun-2 资源档链接到 jun-2-capacity.md。
- `production-operations.md`：日常状态、磁盘、故障、升级和外部复核。
- 同文档记录模型手动调用、按业务日和实体展示的交付通知、整批与回读门禁，以及企业微信回执的核对口径。 [交付批次汇总通知](production-operations.md#交付批次汇总通知)
- [新交付机 SFTP 下载监控](production-operations.md#新交付机-sftp-下载监控) 记录四台 02:00–07:00 的单次结果、07:00 缺项告警及全天逐包明细导出。 [上线与下载对账](evidence/20261130-sftp-download-monitor.md)
- [四机性能监控](production-operations.md#四机性能监控) 记录六列巡检表取数、日切、实际挂载、异常接续、历史恢复播报和群回执核对。
- 历史补传运维需要记录提交前 FTP 日期维护回执、原波到实际实体的调拨证明，以及调拨首波的生产验收。
- 历史补传目录验收记录路由、实际文件证据和分段耗时。比较额外 SFTP 回读与本地读盘时，按同机同批量记录原时长、样本数和恢复等待范围。
- [2026-12-04 Jayden 0802 part-01](evidence/20261204-jayden-0802-part-01/verification.md) 记录父单 2574 的流式建批、三实体分波、终态和独验对账，以及压缩容量差额的实测。
- [2026-12-04 Jayden Incoming 3.0](evidence/20261204-jayden-incoming3-june-3/verification.md) 记录父单 2654 的冻结范围、`june-3/group4` 单实体交付、验收入口及个人播报的终态对账。
- 历史补传建批评估区分中心节点、实际准备机和目标组，分别登记首轮原料准入、准备机保护等待及可迁移范围的快照口径。 [单父批与各组消费的只读复核](evidence/20261130-history-redelivery-plan/四机续跑调度与清理核验.md#单父批与各组消费的只读复核)
- 单父批切换证据对齐审阅 SHA、旧流程最终回执、新父单控制清单及各组独立验收。实时巡检按当前业务日期和实际组显示已受理、已独验与可用空间。 [切换与实测](evidence/20261130-history-redelivery-plan/四机续跑调度与清理核验.md#单父批四组投产)
- 同文档记录单机续交的本地只读波次回放、工作卷与 FTP 分盘取证、真实回验分段计时及 02:00 至 10:00 下载保护边界。
- 重建 API 后须重载 monitor-web 的 Nginx 并复核 `/monitor` 与限定 GET，避免保留旧容器 IP 导致 502。
- 同文档的全量续跑章节：生产预检后按最多 100 包的轮次消费全部剩余包，每轮独立外部验收后按文件白名单回收可重建本地副本，保留最终交付和事实证据。
- 2026-11-25 已授权低磁盘优先保障当日交付；显式 PROD_EVICT_VERIFIED_SOURCE_CACHE=true 可回收本次已验收、无未完成任务引用的源缓存，忽略旧批次未消费规划引用，删除前复查并逐文件留证。
- 独立验收容器采用 2 GiB 上限的私有 `/tmp` tmpfs 减少目标包临时落盘，完整外部 GET/SHA 约束保持；性能结论仅引用完整轮次实测。
- `jun-2-capacity.md`：jun-2 8 核 16G 的生产资源配置、发布边界和运行核验；资源配置通过不代表吞吐实测通过。
- `evidence/20261125-fix/`：本次 6,819 个源包/3,541 个交付包的两包试跑、独立内容与外部验收、并发投影死锁修复和全量运行证据；37 次提交全部交付并独立验收，FTP 全日终检确认 284,004 个目录及 requestId 全局唯一且文件集合、size/SHA 与交付事实匹配。最终验收、健康事实、缓存逐文件回收汇总分别保存在 final-acceptance-summary.json、final-health-facts.json、cache-reclamation-final-summary.json；收尾须复核 37 份验收日志摘要及唯一性报告摘要，完成后结束本批次巡检。
- `evidence/20261127-hao1118-paired-ge5-jun-2/`：批次 167 的 `ge5/products/` 全量交付证据。10,355 个原始包规划为 4,098 个交付包，42 次提交均在 2026-11-27 交付到 jun-2/group1 并通过独立外部验收。`verification.md` 记录实际 URI、证据索引和复核命令。
- `20261127-delivery-report.docx`：汇总 11 月 27 日业务日批次 167、171、231 的 6,511 个验收成品、FTP 当日编号、容量预检、节点耗时及分盘和波次优化建议。批次数量、实际 URI、size/SHA 和复核命令以报告链接的各批验收证据为准。
- `20261127-delivery-report.png`：同一业务日的批次报告图，列出分机成品数、来源及成品 OSS 前缀和 FTP 当日编号，以三批独立验收摘要及逐包事实为准。
- `evidence/20261127-wecom-delivery-summary-receipt.json`：用户按需发送 11 月 27 日汇总的真实企业微信确认，关联三批独立验收。该次由 V31 运行环境中的既有机器人直接发送。
- `evidence/20261126-27-wecom-delivery-summary-receipt.json`：用户手动触发 11 月 26 日至 27 日交付汇总的生产企业微信回执、分日数量和接口用时。
- `evidence/20261128-wecom-delivery-layout-production-test.json`：11 月 26 日至 27 日新版通知的单次生产排版试发、原回执复核及真实企业微信确认。
- `evidence/20261128-wecom-delivery-layout-release.json`：正式群标题、jun-2 发布镜像、监控入口和既有区间的线上去重验证。
- `evidence/20261128-wecom-delivery-progress-0200-receipt.json`：按 11 月 29 日 02:00 的生产快照播报 11 月 28 日交付进度，记录已核验成品、分实体容量和企业微信确认。
- `evidence/20261129-wecom-delivery-progress-0200-receipt.json`：按 11 月 30 日 02:00 的生产快照播报 11 月 29 日交付进度，记录流水线已回验成品、各实体容量和企业微信确认。
- `evidence/20261130-wecom-delivery-0200-receipt.json`：12 月 1 日 02:00 播报 11 月 30 日业务日，核对更换后的成品、分实体容量和企业微信确认。
- `evidence/20261201-wecom-delivery-progress-0200-receipt.json` 记录 12 月 2 日 02:00 的 12 月 1 日业务日流水线回验快照、分实体容量和企业微信确认。
- [2026-12-04 业务日群报告](evidence/20261204-wecom-delivery-summary-receipt.json) 记录两张父单、5,441 个成品、四实体分布和企业微信持久确认。
- `evidence/20261128-delivery-notification-query-timing.json`：11 月 27 日汇总的只读耗时复测，记录 SSH、V31 回环路由、原核对查询和单条汇总 SQL 的计时口径。
- `evidence/20261128-ingest-sample-retention-v33.json`：jun-2 的 V32、V33 生产发布、备份校验、首轮过期归并与采样对账，以及回环看板和通知路由的验证结果。
- `evidence/20261125-three-host-isolated-smoke/`：2026-11-28 在 jun、jun-2、jun-1 各试交付两包，业务日期 2026-11-25。复验逐账户按日期从 1 计数，保留两次提交的独立 FTP GET 成品、账户内文件名与跨机数据去重回执、候选代码和生产只读指纹。另保留 V31 同批次三 FTP 并发领取与归属拒绝测试。隔离验证不作为生产发布验收。
- `evidence/20261128-ftp-policy-v31-smoke-xiem/`：三机上线与生产实测，批次 241 的六包、三个交付单、FTP 前后对账、真实读回及三份波次决策。
- `evidence/20261128-jayden-ge5-three-host/` 保存 Jayden GE5 生产来源清单、三实体真实预检、两日交付分批与验收，以及受控 FTP 历史目录维护回执。
- `evidence/20261129-jayden-ge5-channel-recovery/` 保存渠道回捞来源清单、配额预检、两日交付和三台本地 FTP 回验副本核对与回收审计。历史副本的处置逐文件核对已完成交付、外部验收日志、size/SHA 和实际 FTP 成品。
- `evidence/20261203-jayden-split/` 保存大前缀拆批的只读盘点、中心受理与实际准备机的核对、三机正式提交及逐包外验回执。
- 普通新 OSS 来源流式建批的清单字段、实际条件 GET、旧单差集和逐组验收见 [生产运维](production-operations.md#普通新来源流式建批)。
- 12 月 3 日 Jayden 作业向发起人原 Codex 会话定时发送进度及最终验收结果，确认口径见 [播报证据](evidence/20261203-jayden-split/verification.md#自动完成播报)。
- `evidence/20261129-jun-1-migration-pause.md` 记录 jun-1 迁移目标停服与退役、仅目标机删除数据的授权范围，以及现役节点和中心 API 的核验结果。
- `evidence/20261130-delivery-endpoint-migration.md` 记录三组服务迁移的端口探测、中心 FTP 写入端点、旧机成品抽查、本地门禁和新端验收状态。
- `evidence/20261130-history-redelivery-plan/` 保存新中心的历史 SFTP 缺件盘点、原作业开始时间、逐单和逐包身份、成品和原提单 OSS 对账、四机测速、分日容量、V34 四机发布、8 包真实重跑、FTP 私网修复及独立 OSS、FTP、业务 SFTP 回执。四机续跑记录另含旧缓存回收审计和按实盘、包额、保护窗口核算的 2 TB 日容量。
- `evidence/20261201-1130-provider-code-rebuild/` 保存四实体更名、原料精确清单、11 月 30 日目录更换与逐包内容及业务 SFTP 验收。
- `evidence/20261130-june-3-label-correction.md` 记录第四台平台实体和目录更正、FTP/SFTP 真实回读与四机监控游标核对。
- `evidence/20261130-migrated-index-copy-removal.json` 记录两台交付机迁移后旧索引副本的逐文件清理、盘余实测及服务复核。
- `evidence/20261130-new-center-cutover.md` 记录旧中心停写、最终 PG/MySQL 冷备、新机恢复对账及新拓扑运行核验。
- `evidence/20261130-oss-bucket-switch.md` 记录新桶下载和上传实测、不可变 Pipeline 发布、受控默认来源以及历史成品在新桶的逐包对账。
- `evidence/20261130-sftp-pull-investigation.md` 记录业务方拉取中断的旧端认证时间线、历史目录与交付对账、最新脱敏格式和旧服务停用状态。
- 同批次第 19 单中断后 repair staging 清理竞争的修复证据保留在同目录；ProcessSupport 中断回收子进程、repair 任务目录排他锁及真实重试验收均须分别记录，不能仅凭恢复 API 接受判通过。
- 同目录的 `audit-ftp-directory-uniqueness.py` 只读完整扫描 FTP 当日成品快照，跨包核对请求目录及 requestId 唯一性；排除在途 `.partial`，明确列出快照后新增文件，不能将快照通过当成未来全日通过。
- `evidence/INGEST-MONITOR-20261122/`：jun-2 渠道来源 LIST、趋势、微信发送确认及静默停止的真实观察证据。
- `evidence/INGEST-CARDS-20261122/`：V27 原生单卡日报、目录树统计、窗口规则、历史保留及真实微信 ACK 验收。
- `evidence/INGEST-MINIMAL-20261122/`：历史 V28 七表转三表、一级目录渠道归并、仅展示进数目录、无登录跳转摘要及真实微信群 ACK 验收。
- `evidence/INGEST-CNY-20261122/`：人民币存储单价换算、汇率快照及顶部整月总额的发布验收。
- `evidence/INGEST-DASHBOARD-20261122/`：V29 两表合并、只读 IP 页面、官方存储价预估、进数/真实目标桶量及原生卡片 ACK 验收。
- `schemas/ingest-monitor-card.schema.json`：当前原生卡片及只读历史 payload 的严格白名单 Schema，历史文本仅保存而不发送。
- `ingest-channel-monitor.md`：两表监控、桶下一级目录渠道、24 小时采样保留、微信群播报、配置和无外部 IO 验证。
- `deploy.md`：生产 Compose、V25 至 V33 迁移边界、三机统一发布包、逐台滚动切换及验收回退。
- [服务器信息/迁移信息.md](服务器信息/迁移信息.md)：现役四台的新旧地址、实体和执行组、SFTP 路径及切换验收入口。后续主机、实体、路径或切换状态有变时同步登记，凭据存于受控位置。
- `服务器信息/服务器1.md`：主服务器 V25 阶段和 2026-11-20 资源核验的历史记录。当前部署以 `deploy.md` 和 `jun-2-capacity.md` 为准。
- `服务器信息/服务器1主机部署.md`：给 AI 按变量替换后顺序执行的主机部署手册；已有 FTP 设置 `COMPOSE_PROFILES=` 复用老服务，仅在无老 FTP 时设置 `embedded-ftp` 启用内置 ftp-june。
- `服务器信息/任务机扩展部署.md`：给 AI 执行的变量化任务机/实体扩展手册，包含 PostgreSQL advisory 全局扩展锁、PowerJob 隧道、独立 Worker、复用已有 FTP 或扩展机自带 FTP/SFTP 两种模式、Pipeline 映射、分阶段验收和回退；FTP 账户与密码按实际服务端配置同步，不能写入文档。
- `交付机jun.md`：`alibaba/jun`、`group2` 扩展交付机的实际部署手册；共享 jun-2 主库，使用 group2 自己已有的独立 FTP，任务机只创建自己的 Worker 服务。
- `evidence/20261125-jun-response/`：2026-11-25 jun/group2 返修交付的只读预检。来源 40,185 包、875,204,571,834 字节，全部符合 100 MiB 上限；jun 无额外数据盘且剩余约 239 GiB，尚未创建批次。公网 FTP 超时，受控私网地址的 21 端口 使用现有 Pipeline 凭据登录通过。扩容、受控 FTP 定位修正、Worker 修复版本同步及仅 jun/group2 的不可变批次规划版本就绪前不得提交；preflight-status.json 记录阻断与后续验收要求，不能作为交付通过证据。
- `evidence/PROD-JUN-20261111-205140/`：历史单包黄金生产证据。
- `evidence/20261115_v3/`：当前无合并包下限版本，一次创建、两次各 200 包的真实验证报告、性能报告与完整证据。
- `evidence/20261115/`：此前两次各 100 包的历史验证证据。
- `evidence/001/`：历史 deliveryId=3 首批 200、同单追加 500 的最终 700 包真实证据与容量报告。

不维护旧 MVP、过渡设计、失败历史或历史迁移说明。

## 维护规则

1. 文档只描述当前实现，标明验证模式、实际 ID、迁移版本、外部 size/SHA 和复核命令。
2. 本地逻辑测试、fake/skipped、旧记录不得冒充本次生产通过。
3. 新 Pipeline 必须同时更新 MD、处理器、测试、部署和运维文档。
4. 示例不得新增真实 Secret、签名 URL、密码或私钥；证据目录不得包含完整 definition 或受控配置。
5. 跨会话的日常复盘、可复用故障经验与性能改进跟踪按根目录 [项目记忆与日常复盘](../AGENTS.md#项目记忆与日常复盘) 维护，引用本模块原始报告及验收回执。

## jun-2 本轮验证

本轮验收与性能报告保留在 evidence/JUN2-20261121-REDO/，记录 343 个来源与实际批次包数的区别、旧测试流水重置范围、不可变版本、真实外部复核及小内存主机容量限制。仅实际完成的检查标通过，6000 包配置不代表已压测 6000 包。

2026-11-21 后续扩容为 8 核 16G，于 2026-11-22 发布资源配置，当前资源档见 jun-2-capacity.md，配置与运行核验保留在 evidence/JUN2-20261122-8C16G/；旧性能报告保留原测量硬件和并发口径，不改写成新配置的吞吐证据。

2026-11-26 jun/group2 与 jun-2/group1 联合交付 response-only 的日期按用户指定保持 2026-11-25。group2 模板升级为八实例/并发八，每轮 6000；生产磁盘与截止窗口仍需独立预检，未创建批次不记交付通过。

本次 response-only 后续授权为 02:00 前交付日 20261125、之后 20261126；jun 主力，group1/group2 每轮容量 100/6000。jun 系统盘已在线扩至 1.5 TiB，最终可用约 1.19 TiB；两日 FTP 成品按日期/批次隔离且本次关闭自动日期清理。

response-dual 批次 46 的准备排他、跨机通信修复、资源和真实交付证据记录于 evidence/20261125-response-dual；重复下载只属于来源准备，不计为交付。group3 的当前暂停与独立 App 调度处置以 duplicate-preparer-incident.json 为准。

observe-delivery.py --host-only 用于仅 Worker 的扩展机，仅采集 CPU/内存/磁盘/容器资源；主库事实仍由主机采集。所有采样只读，最终验收后写 .stop 标记停止，不将资源样本当作外部交付证据。


response-only 的 repair staging 优化仅复用同任务不可变正文，metadata 单独复制；单元测试覆盖原目录/正文/ID 不变、输出 SHA 与全量复制一致、跨文件系统回退和拒绝来源链接。真实源样本对比单独标记为局部性能与内容核查，不能代替本次任务的五项外部交付验收。

response-dual 的重复准备事故与处置保存在 duplicate-preparer-incident.json；多 PowerJob App 共用 PG 必须跨 App 检查准备/跨日入口，不能以单 App 无重复实例当全局排他证明。group3 事故时磁盘满暂停，现已按真实收据回收本批已验收源缓存并按原容器恢复，app2 全局准备/跨日继续禁用；本批交付仍限 group1/group2。

2026-11-26 用户纠正 jun 的 FTP 布局：交付直属 {deliveryDate}，启用 cleanupOtherDeliveryDates；只删除专属根下其他合法日期目录，非日期目录及 OSS 历史保留。通过新不可变版本生效，已完成旧路径成品仅按真实节点 size/SHA 白名单迁移并 FTP GET 复核，旧/新 URI 审计保留；不 SQL 改历史节点或覆盖同名不同 SHA。

用户追加：jun、jun-2 都交付到各自日期直属目录，其他日期目录必须保留到北京时间 2026-11-26 07:00 后再清理。07:00 前发布版本 cleanupOtherDeliveryDates=false；之后通过新版本和同机共享 retention 锁执行，保留当前日期、非日期目录及 OSS 历史。

批次 46 的两台一次性 FTP 清理已在 07:00 后执行成功，定时器已退役。 [运维记录](production-operations.md#两组主机协作) · [执行回执](evidence/20261125-response-dual/ftp-seven-executed.json)

Alibaba 波次规划按日期目录与数据库已预留包名去重计算日额度。北京时间 10:00 起，生产提交前按本次业务日自动处理更早的合法直属日期目录，核对在途及账户锁。02:00–10:00 保护已有文件，交付节点只处理当前包。

FTP 业务日目录累计、6,000 包上限及当前实现差异见 [运维手册](production-operations.md#ftp-交付日期目录累计与配额)。保留顺序装箱，生产回验分别记录 canonical 包名与实际 FTP 名。

多机同名成品的新版 OSS 路径、历史版本及跨日复核口径见 `production-operations.md` 的两组主机协作章节。

来源核验区分 source_data 全局 SHA 首次地址与本批当前 URI 成员关系；当前目录需全量名称/大小对应，跨地址复用再做当前 URI 完整 GET/SHA。只读运维工具显式关闭 wire 日志。回收校验可四线程读取，所有校验与二次引用复查通过后才删除。

2026-11-26 实测实例：jun 是经济共享型 ecs.e-c1m2.2xlarge，jun-2 是计算型 ecs.c9i.2xlarge，不能仅按8核16G视作同档算力。镜像/Jar/脚本与运行库摘要一致性、实例元数据及同输入纯内存性能探针保留于 response-dual 证据；探针注明当前负载与非交付证据，不把短测倍数当整批加速比。

续交协调器以 jun-2 线上 systemd 服务为入口，本地断电只影响查看，不影响续交。运维说明必须区分线上已接受任务的执行与下一波自动提交；双端心跳锁、业务故障停写和受控 drain 交接的实际验收记录保存在 response-dual 证据，不能以服务 active 代替交付通过。
