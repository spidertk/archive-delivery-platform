# delivery-core 模块指南

## 职责

领域模型、V25 基线、PipelineEngine、NodeHandler、OSS 批次创建/规划、批次交付消费、执行、暂停、重试、跨日及 OSS/FTP 适配。PostgreSQL 是唯一业务事实源。

## 当前模型

- 血缘为 BATCH_CREATE delivery_submit → source_data/delivery_batch → BATCH_SUBMIT delivery_submit → delivery_task → delivery_node。
- archive-batch 准备阶段完整读取 OSS 原料、按 sha256 写 source_data.unique_key，并按包大小和 entityWorkers 容量规划 delivery_batch；archive-delivery 准备阶段只领取未消费批次包。已发布定义可用 `config.sourceMaterialization=STREAM_VERIFY` 流式核验普通前缀及精确清单。schemaVersion 2 精确清单声明同桶 `sourcePrefix`，逐对象只提供 `objectKey`、`sizeBytes`、`etag`，强制用条件 GET 流式验证并计算 SHA。准备机只用固定缓冲区，V34 不写 cachePath，目标组消费时按冻结位置和 SHA 实际下载。未配置该选项的历史普通批次和 schemaVersion 1 清单沿用同机缓存行为。
- 精确补交仍经四字段创建 `archive-batch`，`ossUri` 指向同桶 `*.archive-sources.json`。清单固定 `schemaVersion:1`、有序 `sources`，条目仅 `objectKey`、`sizeBytes`、`etag`、`sha256`。同桶逐源真实 GET 对照 ETag、字节数、SHA，按清单顺序装箱并写本批 V34 原对象定位。输入清单通过禁覆盖的 OSS 键留存，普通来源仍按前缀发现。
- V34 新计划将本批实际读到的 `source_locator` 冻结在 `delivery_batch`，保留全局 SHA 对应的首见来源。任务下载按本批 locator，迁移前关系为空时读首见 locator；本批修复资格写 `qualified_request_namespace`，只有首次归档的批次可更新全局资格。
- BATCH_CREATE 的 deliveryBatch 唯一，BATCH_SUBMIT 同批次可独立提交多次；不存在旧追加提交、source_data 重复归档或 delivery_mapping。
- delivery_task.artifacts 只含 dataId/sourceArtifact，来源由 delivery_batch.delivery_id+new_file_name 关联；metadata_ids 已删除。
- DeliveryProjectionService 同步提交、批次文件和 BATCH_CREATE 总状态；只有全部规划包 DELIVERED，批次创建总单才 DELIVERED。`batch_extension.packageCount` 只表示已交付包数，初始为 0，不随重规划递增；规划总包数只从 delivery_batch 实时统计。
- 封存的历史对账父批使用 `batch_extension.historyReconciliation=true`。父单保留按包聚合的告警，已有 BLOCKED 或 PAUSED 包的实体暂停继续提交，其他实体可独立消费。异常、未交付和已交付增量按整包首行 `source_seq=1` 核算；每包序号从 1 连续排列，状态在同一短事务内对所有成员更新。普通批次继续使用原有提交状态条件。
- 节点结果、retry/resume/pause、跨日和投影短事务先锁 BATCH_CREATE 父单行，再修改任务、包及提交，与准备和超限重规划锁顺序一致；同批次并发节点不得无序重写全部包。状态未变化的包不重复 UPDATE；外部节点 IO 不得放入父批次锁范围。并发集成测试使用八个真实 PG 事务、两个提交和多来源包验证处理/重试/完成投影。
- 实体与机器容量在 archive-batch `assignment.entityWorkers` 配置，按 maxPackagesPerRound 轮询分配；任务固化实际 worker_group。
- repair 以 `delivery_task.entity_code` 快照写 `metadata.providerCode`，与 OSS 的 `{entityCode}` 路径使用同一事实。实体编码原位更正后，新任务使用新码，已建任务的内容和路径仍按快照执行。
- repair/merge/qualify 从提交 batch_extension 读取批次创建时固化的包大小上限，不设置合并包下限；生产 gzipCompressLevel=5。
- TaskExecutionService 是唯一任务状态推进入口，Worker 不跨组认领、retry/resume/rollover。
- ProcessSupport 在超时、中断和 stdin 失败的所有退出路径结束本次数据面进程子树，并有界等待退出、保留线程中断标记，不能让遗留 Python 与正常重试并写同一任务目录；子进程回收不修改 PG 租约或业务状态。
- 统一执行入口在子进程回收后暂时清除中断标记，先持久化真实失败与有界重试决策，再恢复中断标记，避免连接池等待被中断而留下 RUNNING 状态。

## V25 基线

`V25__batch_delivery_baseline.sql` 创建当前模型并将已有 V24 任务关系迁入 delivery_batch。最终模型不存在 delivery_mapping 和 metadata_ids，不保留旧运行时分支。

`V31__unique_batch_source.sql` 约束同一 BATCH_CREATE 与来源 SHA 对应的 data_id 唯一。新规划遇到重复来源字节会停止；领取在父批次锁内校验整个计划包的 FTP 实体及执行组归属，任一行不匹配都回滚。

`V32__delivery_success_notification_receipt.sql` 建立 API 手动发送的企业微信回执和短时占位，唯一键为业务日期区间与成功任务集合摘要。表由 API 使用，Worker 与投影继续沿现有批次血缘推进，只有真实机器人确认才能写回执。

`V35__reconciled_batch_projection.sql` 为历史对账大父批增加首行的未交付和异常索引，受控父单封存后按子单包状态转移增量更新时间、交付计数和聚合状态。

## 来源监控迁移

V26→V28 为已发布的历史迁移。监控迁移 V29 将 object 快照合入原 sample 并重命名为 ingest_monitor_record，直接 DROP 旧 object；最终只有 record/notification 两张监控表，无兼容视图。record_type 以 CHECK 和部分索引区分当前 OBJECT 与历史 SAMPLE，保留既有采样 ID、状态、通知及真实 ACK。来源窗口和通知日报游标改用 record_id 命名且只读取 SAMPLE。渠道按桶下第一级目录自动推导，同桶一级目录归并但保留业务 source_id/原始 oss_uri。JSONB 当前原生卡片只能链接受控 /monitor，只读历史正文/Markdown/卡片均保留，交付血缘不变。

V33 只添加采样过期索引和 `ingest_source` 的归并列。迁移先保留现有行，API 的监控轮次再按滚动 24 小时原子归并和清理 `SAMPLE`。

## 验证

```bash
./scripts/maven-test.sh -pl delivery-core test
```

`ArchiveModelIntegrationTest` 验证 V25、唯一键、两次独立提交、批次消费、状态联动、暂停和跨日；`BatchPlanningServiceTest` 验证动态装箱与多机轮询容量。模型变化必须同步迁移、Domain、Repository、服务、API、前端、脚本、测试和模块文档。

## FTP 与容量边界

FTP 节点配置只管理传输定位与凭据。Java 将任务的 deliveryDate 和同组共享锁路径传给 Python；历史版本的路径模板仍生效。上传按日期容量保护并只处理当前包。claimNext 在同组事务 advisory lock 内认领，锁不替代租约和 fence。

FTP 下载保护窗口内遇到须等待清理的暂存，脚本返回 DOWNLOAD_WINDOW_WAIT，NodeHandler 转为当前节点 WAITING，按距北京时间 10:00 的剩余时间分段安排复查。等待 locator 仅保存 schemaVersion、nodeId、status，不形成成功产物或消耗错误重试次数。

实体 FTP 地址修复通过 DeliveryEntityService.updateEndpoint：仅允许严格非 Secret locator，以旧 locator 作并发条件；短事务锁提交表后锁实体，禁止存在任何未完成任务时切换地址，账户、业务键和 worker_group 不变。

交付截止统一为交付日次日的 Pipeline deliveryCutoffTime，包括跨日新任务；不能生成已到期的新任务而反复跨日。批次原始交付日不可变，原 cutoff 后可按后续日期提交剩余规划包；来源必须完全匹配，禁止提前切日或日期回退。

BatchPreparationLease 使用 PG 非阻塞会话 advisory 锁保证同一 BATCH_CREATE 只有一个下载/规划执行者，重复 PowerJob 实例立即退出。会话只占一个连接，不持父批次行锁或长事务；断连及异常释放，取得锁后重新读取发现完成事实。

历史镜像索引入口只接受已发布 `reconciledSourceBucket` 及受控路径下的同桶索引和 SHA 绑定分片。按原料 SHA 与大小引用已归档来源，按期内占用排除冲突，原料不在准备时落盘。发布事务写完整父单和整包序号，Worker 消费时按 V34 定位和实际字节继续下载、资格与成品核验。

2026-11-26 用户澄清：V30 将 FTP 实际文件名和实体/日序号从批次包名分离，实体内跨批次原子累计；跨实体各自从 1 开始，批次血缘继续使用 new_file_name。历史文件不在迁移中改名；实物修正另留 GET/SHA 审计。

新版 OSS 上传节点通过 useFtpFileName 使用同一任务的 ftp_file_name，prefix 必须含交付日以及独立的厂商、实体路径段。跨日重分配渠道名时，同名模式必须重新执行 OSS 上传。历史节点配置未设置该字段时仍使用 new_file_name 生成 OSS 对象键。批次消费、来源关联和本地包名继续使用 canonical 名。

BatchRedistributionService 在父单锁内拒绝在途提交，仅改未领取整包归属，不改变包边界/源顺序；按未处理字节平衡并检查每 FTP 日任务上限6000。BATCH_REDISTRIBUTED 事件 payload 白名单 schemaVersion/policyPipelineVersionId/packageCount/deliveryDate/reason/allocations[entityCode,workerGroup,packageCount,sourceBytes]。FtpNamingService 仅接纳逐包真实回验收据并改渠道别名，不改节点结果或交付状态；FTP_NAMES_RECONCILED payload 白名单 schemaVersion/proofSha256/deliveryDate/fileCount/reason。

命名分配先持父批次锁，再持日期命名 advisory 锁（730013）和实体日期计数行锁；多目标提交不会因实体顺序不同交叉死锁，编号仍按实体独立。
