# Archive Delivery Platform 维护基线

## 项目记忆与日常复盘

- 工作知识维护在同级仓库 [personal_work_konwledge](../personal_work_konwledge/README.md)。开始实质维护或跨会话续接时，先读其 [AGENTS.md](../personal_work_konwledge/AGENTS.md)，再从 [本项目工作项](../personal_work_konwledge/memory/projects/archive-delivery-platform/01-problem.md) 恢复问题、当前快照与有效决定，按需读取证据及项目知识。
- 用户说“监控情况”时，按知识库的 [交付监控情况](<../personal_work_konwledge/knowledge/数据工程/Archive Delivery Platform/交付产出报告规范.md#交付监控情况>) 复核并返回固定实体表。手动查询与定时播报都包含规划包、已交付包、已独验包、未终态与阻塞、CPU 和磁盘指标。
- 用户指定交付来源、业务日和实体后，按最后确认的范围执行，先读知识库的 [开工、切换与播报核对项](<../personal_work_konwledge/knowledge/数据工程/Archive Delivery Platform/多机扩容与任务协同手册.md#开工切换与播报的核对项>)。默认由中心创建一张父单，实际准备 Worker 完成归档和装箱，各组按实盘和当日配额从同一父单分波提交。改变已确定的父单数量前先确认。个人播报按当次约定绑定发起人的主会话并核对首次实际送达。
- 交付、故障处理或性能实验形成实质变化时，本轮收尾更新本项目快照。可复用经验归入知识库的 `knowledge/数据工程/Archive Delivery Platform/`，性能候选保留验证状态、基线和衡量口径。日常总结只写有新增依据的内容。
- 本仓库保留代码、运行规范与验收证据。知识库使用带日期、批次、版本和核验范围的脱敏摘要及链接。继续生产任务前按需核验运行事实，真实写入遵守本项目授权和预检规则。
- 涉及其他项目时，从知识库的 [数据工程项目联动](../personal_work_konwledge/knowledge/数据工程/项目联动.md) 查交接边界与证据，各项目继续维护自己的工作项。

## 当前基线

Archive Delivery Platform 基于 PowerJob + 不可变 PipelineVersion。PostgreSQL 是业务事实源，PowerJob 只触发通用入口。流程固定为 `archive-batch` 创建并规划 OSS 批次，`archive-delivery` 多次消费批次包。

- 批次基线为 `V25__batch_delivery_baseline.sql`，V26 增加来源监控与三个渠道登记，V27 切换聚合卡片，V28 精简渠道，V29 合并为两张监控表及只读看板，V30 将 FTP 实际文件名及实体业务日序号独立于批次包名，V31 约束同一批次内来源只规划一次，V32 建立手动交付汇总通知回执，V33 增加来源历史采样保留；全新库创建当前模型，已有线上 V24 数据在迁移中转入批次关系。不得恢复旧运行时流程或平行模型。生产部署核验见 [数据库迁移](docs/deploy.md#2-数据库迁移)。
- V34 在 `delivery_batch` 固化本次实际校验的 OSS 读取位置与资格；同 SHA 复用全局来源身份，历史首次归档位置与已有资格保留。Worker 与独立验收使用本批位置，迁移前规划行沿用原始位置。
- V35 为对账父单增加状态投影索引及按组提交隔离。历史镜像导入经已发布 Pipeline 指定桶和受控分片，按 SHA 与大小复用已有来源，原料真实 GET 和校验在实际组消费时执行。父单一次确认整包和组归属，后续使用原接口多次提交，中心 PostgreSQL 持续记录所有已领取、已验与异常状态。
- 批次创建只下载 OSS、归档 `source_data`、规划 `delivery_batch`，交付 DAG 为 `sourceDownload → mergePackages → repair → qualify → targetUpload → ftpDownloadVerify`。
- 核心血缘：`BATCH_CREATE delivery_submit → source_data/delivery_batch → BATCH_SUBMIT delivery_submit → delivery_task → delivery_node`。`delivery_mapping` 和 `delivery_task.metadata_ids` 已删除。
- `deploy/pipelines/*.md` 是 Pipeline 和黄金用例的唯一 review 来源；生成配置不提交、不进入镜像。
- 本地基线为 `scripts/local-pipeline.sh`，不访问真实 OSS/FTP；生产基线为 `scripts/production-registry.sh <caseId|all>`，必须执行真实外部验证。

## 开发约束（不要随意更改已有约束）
* 新增代码写有效业务注释，方法内代码超过五行，必须要有明确注释，注释表达用途和必要约束，不要只复述接口或函数名称，说明输入输出事实及安全/状态边界。
* 新增复杂业务逻辑时应优先保证业务的可扩展性，拆分职责，控制函数复杂度，并对稳定流程和可变策略建立清晰边界，可根据实际场景适当使用策略，工厂、模版方法，责任链等设计模式，但不得为了套用设计模式引入没有必要的抽象层级。
* 每次变更同步相关模块 AGENTS.md,总结每个模块的功能和用途，和必要的一些约束。
* 未提交 git 前不做老字段、老 API、老节点或老数据兼容，不留平行实现。
* 修改模型必须同步迁移、Domain、Repository、服务、API、前端、脚本、测试和对应 AGENTS。
* 所有目标表、列、枚举必须有 COMMENT ON；JSONB 必须有 Schema、用途和白名单字段。
* 不处理无关既有失败或用户文件；测试临时产物必须清理，真实验收要求保留的产物除外。


## 项目约束

1. 批次创建接口只接收 `ossUri + pipelineCode(archive-batch) + deliveryDate + deliveryBatch`；交付提交只接收同名单元及 `targets[vendorCode,entityCode,targetCount]`。cutoffAt 由 Pipeline 推导，不传数据库 ID、Secret、节点列表或 Shell。
2. BATCH_CREATE 的 deliveryBatch 唯一且 submitted_at 为空；BATCH_SUBMIT 可在同一批次独立提交多次，每次按 targetCount 领取未消费包，不走旧追加或重复请求幂等逻辑。
3. `source_data.unique_key=sha256` 全局唯一；不同业务批次可引用同一来源，同一 BATCH_CREATE 内同一来源只出现一次。delivery_batch 保存原始/合并文件名、source_seq、实体、worker_group、消费 delivery_id 和状态。整包只能由计划归属的 FTP 实体和执行组领取。
4. 批次创建按 maxPackageBytes 顺序装箱全部包，不设置合并包下限，剩余小尾包也必须交付；当前原始包和最终包最大 100 MiB，不切分原始文件，超限包下载前过滤。交付任务 new_file_name 必须等于批次包名，并通过 delivery_id+new_file_name 获取来源。
   新版 archive-delivery 的 OSS 上传启用 useFtpFileName 时，OSS 和 FTP 共用任务创建时分配的 ftp_file_name。OSS 路径按业务日期、厂商与实体隔离，跨日从 OSS 上传节点或更早节点重跑。历史不可变版本按各自路径规则执行。
5. `archive-batch` 的 `assignment.entityWorkers` 配置实体与实际 worker_group 的 `maxPackagesPerRound`；按容量逐轮分配全部包，任务创建时固化实际机器组，retry/resume/跨日不得跨组。
6. merge 对每个源包只安全解包一次；repair 在私有 staging 修复并只最终封包一次，生产 gzipCompressLevel=5。包大小上限从 BATCH_CREATE 的 batch_extension 读取。新批次规划来源合计预留 5% 修复开销；已有包 repair 超限时只移动完整源包到追加批次包并从 sourceDownload 重跑，禁止切分原始文件或放宽上限。
7. repair 使用 entityCode 写 metadata.providerCode，保留原始 requestId 和目录名（支持 UUID 等真实格式）；缺失、冲突或重复目录直接失败，不补号、不改名。requestTime 保留源日期并规范为 `yyyy-MM-dd HH:mm:ss`；拼接 gzip/TAR 必须完整读取。PostgreSQL 死锁和超限重规划冲突按有界退避重试，不直接 BLOCKED。
   新交付的四个业务编码固定为 `june`、`june-1`、`june-2`、`june-3`。修复读取任务创建时固化的实体编码，历史任务与不可变 Pipeline 保留各自快照。
8. 同 URI+版本源包仅复用同机 source-cache，跨执行组没有缓存时回退真实 OSS，不共享工作目录。
9. Secret 只属于 Pipeline 节点，不进入实体、日志、事件、Manifest、看板、普通 API、证据或 CI。
10. 禁止清空 OSS/FTP 历史、同名不同 SHA 覆盖、SQL 直写 SUCCEEDED/DELIVERED、删除租约或伪造节点结果。
11. 同批次状态修改统一在短事务先锁 BATCH_CREATE 父单，再修改任务/包/提交和投影；节点结果、运维操作与跨日保持相同锁顺序，外部节点 IO 不持有该锁。

## 黄金验证与 CI

2026-11-29 用户确认，生产回验副本在对应提交通过五项独立验收后及时回收。只按回执、原日志 SHA、PG 终态和无在途引用删除对应执行机 Docker 工作卷中的 `ftp-verify` 精确文件，逐文件核对 size/SHA 并留证。已验收来源缓存仍按现有低水位及引用规则处理。业务 FTP 交付目录、目标 OSS、manifest 和数据库事实继续保留。

2026-12-01 用户要求逐包验收后回收本机过程临时文件。历史补传常规波次在五项独立验收后，直接在目标机实际 FTP 目录核对实体、业务日、文件类型、大小、SHA-256 和同包暂存。完成后回收对应工作卷副本。先前业务 SFTP 回读按已保存的原凭证接续。2026-12-02 用户将保护期调整为北京时间每日 02:00–10:00，保护业务 FTP/SFTP 上的已有文件和其他日期目录，期间可回收同机工作卷已验收的精确临时副本。

2026-12-01 用户明确要求 `june` 完成登记后及时收尾。历史补传中，其他三台各自从本批冻结的原料 OSS 下载。对应子单受理且 V34 清单、唯一远程归属和实际准备文件 size/SHA 对齐后，允许回收 `june` 上的本批准备副本。其他未完成批次引用继续保护。`june` 自己的来源副本在五项独立验收和实际成品核验后及时回收，历史专项的旧已验副本按原凭证补清。业务文件与持久清单仍按原有证据及保护窗规则管理。

2026-12-01 用户要求将保护窗外历史 FTP 日期维护接入每次新提交，按目标机账户排他锁和实际业务日自动执行。历史补传由中心根据现有完整波与四机实时预检自动调拨，优先接续已绑定工作、处理更早的未受理波。原料清单和包边界固定，调拨先记录再受理，任务与成品按实际实体归属并完成全局去重和独立验收。 [生产运维](docs/production-operations.md#授权后的全量批次续跑)

1. 每个 Markdown Pipeline 必须声明定义、targets、expected.taskCount/nodeTypes 和生产外部检查；缺少 NodeHandler 或黄金用例不得合入。
2. `GoldenPipelineDefinitionTest` 检查真实 NodeHandler 注册并用无外部 IO 替身执行同一 DAG，不作为交付证据。
3. 默认本地验证包括 MD 注册、Python/Maven/前端测试、V25 建库幂等、Shell/Compose 静态检查，不访问真实业务文件。
4. 生产每个 case 独立预检、创建批次、提交、等待 DELIVERED，并核对 SOURCE_GET、TARGET_GET、FTP_GET、SIZE_SHA、NO_PARTIAL。
5. 证据必须包含实际 batchDeliveryId/deliveryId/taskId、PipelineVersion、迁移版本、URI、size/SHA、原始文件/批次包/任务数量和复核命令。
6. skipped、fake/Local Node、仅 Repository 写入、PowerJob 绿色实例、API ACCEPTED 和本地替身均不能作为生产交付通过依据。

## 模块

| 模块 | 当前职责 |
| --- | --- |
| `delivery-core` | V25、批次创建/规划/消费、PipelineEngine、NodeHandler、执行、暂停、重试和跨日 |
| `delivery-server` | 批次与交付 API、实体/Pipeline 管理、看板、静态前端、健康检查及独立 service/ingestmonitor 渠道监控 |
| `delivery-worker` | PowerJob 通用触发、有界执行、黄金定义和生产外部验证 |
| `web` | 批次创建、交付提交/看板、暂停继续、任务时间轴、retry/resume |
| `nodes/python` | 安全解包、目录合并、repair、一次封包和 FTP 验证 |
| `deploy` | 生产 Compose、镜像、受控配置模板和 Markdown Pipeline 注册 |
| `scripts` | 本地门禁、生产注册、PowerJob 初始化、配置发布和证据采集 |
| `docs` | 当前黄金验证、生产运维和 AI 维护规范 |

## 常用命令

```bash
./scripts/local-pipeline.sh
python3 -m unittest nodes/python/test_archive_repair.py scripts/test_pipeline_registry.py -v
./scripts/maven-test.sh test
cd web && npm ci && npm run test && npm run build
./scripts/production-registry.sh archive-batch-jun
./scripts/production-registry.sh all
```

生产真实写入必须显式授权并先通过预检。失败不得继续，未执行或 skipped 均记为未验证。日常运维见 `docs/production-operations.md`，AI/PR 规则见 `docs/pipeline-maintenance.md`。

## jun-2 日期保留策略

2026-11-21 经用户明确授权，jun-2 的 archive-batch 每轮容量为 6000 包。旧测试流水重置为一次性授权。当前 Alibaba 日期保留由厂商波次策略按本次提交业务日生成候选。用户于 2026-11-29 授权生产续交及标准提交入口在下载保护窗外自动清理更早的合法直属日期目录，持同机 FTP 账户排他锁并核对无在途任务。业务日期、非日期目录及 OSS 保留。

## jun-2 8 核 16G 资源档

2026-11-25 用户明确授权磁盘不足时优先清理无用本地缓存，保障当天交付。本次 `20261125-fix` 批次 8 可显式启用 `PROD_EVICT_VERIFIED_SOURCE_CACHE=true`：仅回收本次已独立验收提交的可重建源缓存与 FTP 回验副本，旧批次未消费的规划引用不阻止回收；本批次未交付来源及所有已建未完成任务引用仍保护。删除前复查引用和 size/SHA，逐文件留证，保留最终 OSS/FTP、manifest、数据库事实和租约。

生产模板为 8 个同机 group1 Worker、组内并发 8、批次下载线程 16，Worker/API heap 上限各 512 MiB，每 Worker PG 连接池上限 4；所有 Worker 共用一个应用镜像并继承相同环境与本地卷。maxPackagesPerRound=6000 不变。资源配置与实际吞吐分开验收，旧小内存实测不能作为新规格性能证据；发布和容量边界见 docs/jun-2-capacity.md。

## 来源监控边界

来源监控不改变 V25 批次交付血缘。V29 监控迁移仅保留 ingest_monitor_record 与 ingest_monitor_notification；record_type=OBJECT 保存当前快照，SAMPLE 保存增量与趋势，以 CHECK 和部分索引隔离。V29 直接删除旧 object 表、将 sample 重命名，不保留旧表或兼容视图；状态仍复用 ingest_source。渠道由桶+第一级目录推导，同渠道登记范围聚合去重且扫描范围保持原 URI。业务集中在 delivery-server/service/ingestmonitor。原生群卡片链接受控 IP 的 /monitor 只读页面，页面展示存量、基线后累计进数、北京时间今日进数与真实成功上传的目标桶；不把存量当成传输量。存储费只按新加坡标准 LRS 官方价 US$0.017/计费GB/月估算，按有日期的参考汇率统一折算人民币，顶部明确标记当前总存储量存放一个月的预估总费用；标明预估与监控范围，不计算下载费。公网入口只放行看板、静态资源与限定 GET 监控查询；管理 API 保持回环。每日一次、持续进数 30 分钟后主动及小时非空增量规则保持，只列实际进数目录。

本次用户授权的群机器人 webhook 是通知专用运行时 Secret，仅保存在 API 受控 .env；OSS/FTP 凭据仍只属于已发布 Pipeline 节点。所有 Secret 均不得进入来源表、观察事实、日志、看板、普通 API、证据或 CI。生产通知只有企业微信 errcode=0 才算成功，不以 HTTP 200 或 outbox 入队代替。

来源历史 `SAMPLE` 滚动保留 24 小时，最近 `OBJECT` 快照继续参与下一轮完整 LIST 比较。V33 在既有 `ingest_source` 保留过期累计、趋势起点快照及未播报增量，由 API 在监控全局锁内分批原子归并和清理。趋势和目录明细只查询最近 24 小时，群回执及监控游标保留。 [保留与核验](docs/ingest-channel-monitor.md#采样保留)

## 交付批次汇总通知

用户明确要求手动触发，由模型调用回环管理接口并传入含首尾的业务日期区间。PostgreSQL 用一条只读 SQL 核对整批状态、逐包 OSS 与 FTP 回读事实，并按有效成功任务的业务日期计算总量和实体明细。群消息先给总量，再按业务日展示交付实体、成品 GB 和包数。复用现有机器人，V32 回执按相同区间与成功任务集合去重。通知采用流水线事实口径，生产五项独立验收仍按现行证据规则核验。 [管理接口与运维](docs/production-operations.md#交付批次汇总通知)

## 业务 SFTP 下载监控

北京时间每日 02:00（含）至 07:00（不含）核对四台业务 SFTP。每台都出现网络登录和整包读取后发一次企业微信通知。07:00 未齐时只发一次告警，逐台列出缺项或采集未确认。按北京日期和企业微信回执去重。业务成品的读取关闭明细全天记录，含实体、业务日、文件名、读取时间、字节数、完整标记和来源类别，可从中心按读取日导出 CSV。 [采集与对账](docs/production-operations.md#新交付机-sftp-下载监控)

## jun / group2 本次扩容

2026-11-26 用户授权 jun与 jun-2/group1 共同交付 response-only 来源，交付日期固定 2026-11-25。jun 已核实 8 核 16G；group2 模板扩为八个同机 Worker、总并发 8、heap 512 MiB、PG 池 4、下载线程 16，每轮规划容量 6000。新增 1 TB 磁盘需以 lsblk/df 实际挂载结果验收；空间与 Pipeline 截止窗口未通过前不能创建批次。旧 FTP、历史交付和租约保留。

2026-11-26 本次 response-only 追加授权：jun 为主力，批次规划仅本次采用 jun-2/group1=100、jun/group2=6000；历史不可变版本不变。02:00 前按 2026-11-25，之后未完成及新消费包按 2026-11-26 继续。用户随后明确纠正 jun 目录：新版本 FTP 路径恢复 {deliveryDate}，两台均采用日期直属目录；2026-11-26 07:00（北京时间）前 cleanupOtherDeliveryDates=false，07:00 后才启用并清理其他合法日期目录，只保留当前合法日期目录，非日期目录及 OSS 历史不动。已完成旧版本文件由一次性受控迁移逐包校验后移至日期直属目录，留存旧/新 URI 与 size/SHA 审计，不修改历史 Pipeline 或伪造节点结果；同名不同 SHA 始终拒绝覆盖。

Alibaba 波次策略按业务日期目录合并已预留包名、成品和同包暂存，旧日期文件仅占用真实磁盘空间。北京时间 10:00 起，标准生产提交前可处理早于交付日及当前日的日期清理候选。多日续交按每次提交的当前业务日计算候选。FTP 上传持同机账户共享锁与包锁，只处理本包。生产提交前在执行机复核账号、日期、保护窗口及在途任务后按授权逐项清理并留证，动态重算磁盘容量。

2026-11-28 用户建立 FTP 业务下载窗口，2026-12-02 将其调整为北京时间每日 02:00（含）至 10:00（不含）。允许新增全新文件及只读回验，禁止删除、替换或移走现有 FTP 文件。留存的同包暂存等到窗口结束后按正常重试处理。日期维护先核对线上 Pipeline 的日期路径，只处置提交业务日之前的合法直属日期目录。10:00 起下一波提交前按当前策略重算并清理。

2026-11-26 用户澄清：每个 FTP 实体按交付日期分别从 1 累计，跨批次不重置；两台允许同名但来源数据不能重复。保留原顺序装箱，仅调整未领取包的机器分配。

2026-11-26 后续运维：V30 分离 FTP 当日实体内累计名与 canonical 批次包名；每台 FTP 按实体和业务日从 1 跨提交累计。当前日期目录的累计及 6,000 包业务上限见 [FTP 交付日期目录累计与配额](docs/production-operations.md#ftp-交付日期目录累计与配额)。用户选择保留原顺序装箱，只调整未领取包；本批次当前总归属 jun/group2=6000、jun-2/group1=5508，原 PipelineVersion22 不改。存量1702/200经逐包旧/新FTP GET与SHA更名并接纳审计。用户要求批量前先检查两边FTP目录，未明确确认前不得创建新试跑或批量提交。

2026-11-26 10:20 用户明确“继续”，目录复核暂停已解除；授权恢复本批交付并实测配置、线程与效率。先两组各两包真实新命名验收，通过后恢复最多100包波次，持续遵守每台6000、独立当日序号、原始顺序和02:00窗口。

2026-11-26 本地电脑重启/断电暴露续交协调器的本地存活依赖：线上已接受任务继续，后续波次需由协调器提交。协调器迁至 jun-2 线上 systemd 常驻，保留中心事实和真实逐波验收；双端进程锁增加心跳/失联超时，业务或验收故障写停写标记，守护重启不能绕过。交接必须先 drain 本地、验收在途波次并释放双锁，再启动线上唯一实例；受控专用 SSH 密钥仅保留线上，不复制操作者私钥，不开放管理 API。
