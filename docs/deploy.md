# 当前生产部署手册

## 1. 拓扑

`deploy/docker-compose.production.yml` 启动 PostgreSQL 16、MySQL 8.0.36、PowerJob Server 5.1.7、archive-server，以及同机 group1 的 8 个 Worker（`worker-1` 至 `worker-8`，默认组内并发 8）。隔离 ftp-june 仅在 `COMPOSE_PROFILES=embedded-ftp` 时启动；复用已有 FTP 时设置 `COMPOSE_PROFILES=` 并沿用其账户配置。2026-11-30 切换后的中心 PostgreSQL、PowerJob 管理和调度端口均绑定回环，异机 Worker 经受限私网 SSH 转发访问。同机 Worker 使用 Compose 内网的 `powerjob-server:7700` 和 `powerjob-server:10010`，内置 FTP 在 Compose 内网提供服务。 [当前四机迁移登记](服务器信息/迁移信息.md)

同机 Worker 共享本机 archive_data，不同服务器不共享目录。禁止 `down -v`、清库、清空 Bucket/FTP 或同名不同 SHA 覆盖。

## 2. 数据库迁移

V25 建立批次交付模型，V29 合并来源监控事实表并提供只读看板，V30 将 FTP 实际文件名和实体业务日序号独立于 canonical 批次包名。复用运行服务时也须核对迁移及本次绑定的 PipelineVersion。 [V30 迁移](../delivery-core/src/main/resources/db/migration/V30__daily_ftp_file_identity.sql) · [近期验收](evidence/20261127-hao1118-paired-ge5-jun-2/verification.md)

V31 增加批次内来源唯一约束。发布 V31 前先只读核对 `delivery_batch` 是否存在重复的 `(batch_delivery_id,data_id)`，发现重复时须核清历史交付再处理，迁移不修改已有来源或成品。 [V31 迁移](../delivery-core/src/main/resources/db/migration/V31__unique_batch_source.sql)

V32 为手动交付汇总创建空回执表。交付通知接口发布时核对 archive-server 已应用 V32，并沿用 API 配置中的 `ARCHIVE_INGEST_MONITOR_WEBHOOK_URL`。 [V32 迁移](../delivery-core/src/main/resources/db/migration/V32__delivery_success_notification_receipt.sql) · [手动通知接口](production-operations.md#交付批次汇总通知)

V33 在既有来源表增加归并字段和按采样时刻清理的部分索引。迁移仅建索引和列；部署新版且启用来源监控后，API 逐轮对超出 24 小时的 `SAMPLE` 先归并再清理。发布前备份来源记录及累计口径，回滚到旧 API 前按备份恢复所需历史，避免只从近期明细计算累计。 [V33 迁移](../delivery-core/src/main/resources/db/migration/V33__ingest_monitor_sample_retention.sql) · [采样保留](ingest-channel-monitor.md#采样保留)

V34 在 `delivery_batch` 记录本批实际验证的来源定位和资格。全局来源 SHA 唯一，首次归档定位和已有批次资格继续有效。发布前备份 PostgreSQL，排空准备与执行，先让 API 验证迁移再滚动四机 Worker。首个重跑批次创建前，核对所有接单和执行 Worker 的实际 JAR 版本一致。 [V34 迁移](../delivery-core/src/main/resources/db/migration/V34__batch_source_locator.sql)

2026-11-30 新中心实际完成 V34 迁移及四台 22 个 Worker 滚动更新。8 包历史重跑通过独立 OSS、FTP 和业务 SFTP 真实回验。 [生产验收](evidence/20261130-history-redelivery-plan/重跑计划列表.md#生产小量试跑结果)

2026-12-01 新中心为 SHA 对账父单应用 V35，四机实际按 8／8／4／4 滚动发布。旧 PipelineVersion 的准备流程和已受理任务可按历史语义复核。新模式由版本 764 的 `reconciledSourceBucket` 开启，交付继续用版本 760。 [单父单切换证据](evidence/20261130-history-redelivery-plan/四机续跑调度与清理核验.md#单父批四组投产)

- BATCH_CREATE 保存 OSS 批次总单，BATCH_SUBMIT 保存每次独立交付提交。
- source_data.unique_key 固定为 sha256；delivery_batch 保存原始文件到合并包、实体、Worker 和消费提交的关系。
- delivery_mapping 和 delivery_task.metadata_ids 已删除，旧线上关系在迁移时转入 delivery_batch。
- 升级前必须备份；server/worker 使用 ignore-missing-migrations 接受已有历史。

```bash
docker compose -f deploy/docker-compose.production.yml --env-file deploy/.env \
  exec -T postgres psql -U archive -d archive_delivery -Atc \
  "SELECT version,success FROM archive_delivery.flyway_schema_history ORDER BY installed_rank DESC LIMIT 3;"
```

核对目标发布所需的迁移均已成功。当前生产黄金入口检查至少 V34。渠道监控配置见 [ingest-channel-monitor.md](ingest-channel-monitor.md)。

## 3. 受控配置

```bash
cd /opt/archive-delivery-platform
# 只在首次配置且 .env 不存在时初始化。
test ! -e deploy/.env && install -m 600 deploy/env.production.example deploy/.env
```

新环境按受控参数运行 `scripts/provision-production-config.py`。已有机器沿用原有 `deploy/.env`、Compose 项目、数据卷、PowerJob App 和 FTP 定位。 `pipelines/*.md` 是唯一定义来源。archive-batch 独占 maxPackageBytes 和 entityWorkers 容量映射；archive-delivery 定义交付 DAG、路径和凭据。真实 Secret 只在发布时从 `.env` 注入，不进入 Git、日志或证据。

## 4. 生产黄金验收入口

两组黄金用例的第二组 FTP 地址通过受控 `deploy/.env` 中的 `PROD_ENTITY_2_HOST` 提供。登记入口在启动服务前校验该字段，独立回验使用本次生成的目标快照。

```bash
./scripts/production-registry.sh archive-batch-jun
# 或全部注册 case
./scripts/production-registry.sh all
```

执行从核验 Flyway 已成功应用 V34 开始。后续顺序为 PowerJob 通用调度 → 发布 archive-batch/archive-delivery → 来源/实体 → 真实预检 → 创建并规划一次 OSS 批次 → 每次独立提交和消费 → 有界等待 → 独立 OSS/FTP 验证和证据。

批次创建执行真实 OSS 下载和装箱；交付执行 merge 请求目录、repair 按 entityCode 修复并只最终封包一次、qualify、OSS SDK PUT/HEAD/GET、FTP 上传下载核验。生产 gzipCompressLevel=5。

该入口按配置启动或重建服务，并受理真实批次。已有三台机器更新 Worker 时使用下文的滚动发布步骤。

## 5. 证据与运维

成功证据位于 `docs/evidence/<deliveryBatch>/`，必须包含 batchDeliveryId、每次 deliveryId/taskId、两个 PipelineVersion、实际迁移版本、节点 locator、外部 URI、size/SHA、原始文件/批次包/任务数量和复核命令。日常运维见 `production-operations.md`，AI review 见 `pipeline-maintenance.md`。

## 6. 三机 Worker 滚动发布

本节用于现有生产机器。新增机器先按 [任务机扩展部署](服务器信息/任务机扩展部署.md) 建好网络、实体、PowerJob App 和本机数据卷。以下是 2026-11-28 实测的运行分布，发布前核对现场 Compose 标签和在运行的服务名。 [三机上线及实际验收](evidence/20261128-ftp-policy-v31-smoke-xiem/verification.md)

| 机器 | WorkerGroup | Compose 文件 | 项目 | 已验收服务 |
| --- | --- | --- | --- | --- |
| jun-2 | `group1` | `deploy/docker-compose.production.yml` | `archive_delivery_production` | `worker-1` 至 `worker-8` |
| jun | `group2` | `deploy/docker-compose.worker.yml` | `deploy` | `worker-4` 至 `worker-11` |
| jun-1 | `group3` | `deploy/docker-compose.worker.yml` | `archive_jun1_worker` | `worker-4` 至 `worker-6` |

### 制作统一发布包

从已审核的同一源码快照构建一次。在 Linux amd64 构建机的仓库根目录执行。发布快照应包含 [续交脚本](../scripts/production-remaining.py)、[厂商规则](../nodes/python/ftp_policy.py)、[上传守卫](../nodes/python/ftp_capacity.py) 和 Worker 源码。Java 节点与宿主机只读挂载的 Python 脚本须来自同一快照。

```bash
set -euo pipefail
release_dir="$(mktemp -d)"
image="archive-delivery-worker:$(date -u +%Y%m%dT%H%M%SZ)"
docker build -f deploy/Dockerfile.worker -t "$image" .
docker image save "$image" | gzip -1 > "$release_dir/worker-image.tar.gz"
docker image inspect --format '{{.Id}}' "$image" > "$release_dir/image.id"
docker run --rm --network none --entrypoint sha256sum "$image" /app/app.jar > "$release_dir/worker-jar.sha256"
printf '%s\n' "$image" > "$release_dir/image.tag"
(
  cd nodes
  find python -type f -name '*.py' -print0 | sort -z | xargs -0 sha256sum
) > "$release_dir/python.sha256"
tar --exclude='__pycache__' --exclude='*.pyc' -czf "$release_dir/worker-files.tar.gz" \
  nodes/python scripts/production-remaining.py scripts/production-pipeline.sh deploy/pipelines/archive-delivery-jun.md
(
  cd "$release_dir"
  sha256sum worker-image.tar.gz worker-files.tar.gz image.id image.tag worker-jar.sha256 python.sha256 > SHA256SUMS
)
printf '%s\n' "$release_dir"
```

### 逐台激活与验收

1. 获得生产发布授权后先停止新增提交，等待在途节点结束并独立验收已接受的交付单。记录每台当前镜像和 Python 目录版本、现行 PipelineVersion、Flyway 及实际磁盘余量，并按 [升级和备份](production-operations.md#5-迁移备份和升级) 做预检。升级 V31 时先核对批次内重复来源。
2. 分发同一个发布包。各机在私有目录中执行 `sha256sum -c SHA256SUMS`，再用 `docker image load -i worker-image.tar.gz` 装载镜像并核对 `image.id`。把 `worker-files.tar.gz` 解到私有暂存目录。备份当前 Python 目录和镜像设置；更新整棵 `nodes/python` 只读挂载及续交脚本，在现有 `deploy/.env` 中仅更新 `ARCHIVE_WORKER_IMAGE`。保留各机自己的网络、应用名、角色、凭据和卷。
3. 先切换 jun-2 并验证主库 Flyway、API 健康和 Worker 注册，再依次切换 jun、jun-1。每台只重建已经核对过的 Worker 服务。在 `/opt/archive-delivery-platform` 使用上表对应的 `project`、`compose_file` 及明确的 `workers` 数组。`release_dir` 指向当前机器收到的发布包目录。

   ```bash
   compose=(docker compose --project-name "$project" --env-file deploy/.env -f "$compose_file")
   "${compose[@]}" config --quiet
   "${compose[@]}" up -d --no-deps --no-build --force-recreate "${workers[@]}"
   "${compose[@]}" ps "${workers[@]}"
   for worker in "${workers[@]}"; do
     "${compose[@]}" exec -T "$worker" sha256sum -c - < "$release_dir/worker-jar.sha256"
     "${compose[@]}" exec -T "$worker" sh -ec 'cd /app/nodes && sha256sum -c -' < "$release_dir/python.sha256"
   done
   ```

4. 核对三机运行中的 JAR、挂载脚本、镜像和 `ARCHIVE_WORKER_GROUP`，逐 App 确认准备和跨日入口唯一。定义变更通过正常 API 发布新 PipelineVersion，保存既有版本。三机试单的分配以授权批次为范围，常规批次沿用既定分配。按当前有效交付日各试两包，分别完成 SOURCE_GET、TARGET_GET、FTP_GET、SIZE_SHA、NO_PARTIAL，再恢复续交。
5. 任一机器失败时停止后续切换和新增提交。按核验过的备份成套恢复该机镜像、Python 与续交脚本，再复核 Flyway 兼容性、Worker 注册和既有任务。数据库事实、租约、FTP、OSS 和已发布版本原样保留。

波次决策属于单目标全量续交的显式功能，使用 `PROD_DELIVER_ALL=true` 和 `PROD_ADAPTIVE_WAVES=true`。多机测试先分别复算各目标的真实快照，通过正常提交领取已规划的包。北京时间 02:00–07:00 的 FTP 保护规则始终有效。 [续交与波次回放](production-operations.md#波次回放与分盘复测)

```bash
python3 scripts/production-remaining.py --replay \
  docs/evidence/20261128-ftp-policy-v31-smoke-xiem/wave-plan-jun-2.json
```
