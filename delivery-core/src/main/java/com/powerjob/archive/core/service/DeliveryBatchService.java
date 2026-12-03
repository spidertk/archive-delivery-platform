package com.powerjob.archive.core.service;

import com.aliyun.oss.OSS;
import com.aliyun.oss.model.GetObjectRequest;
import com.aliyun.oss.model.ListObjectsV2Request;
import com.aliyun.oss.model.OSSObjectSummary;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.powerjob.archive.core.config.ArchiveProperties;
import com.powerjob.archive.core.domain.DiscoveredObject;
import com.powerjob.archive.core.domain.DeliverySubmit;
import com.powerjob.archive.core.domain.SourceData;
import com.powerjob.archive.core.pipeline.OssNodeConfig;
import com.powerjob.archive.core.pipeline.PipelineDefinition;
import com.powerjob.archive.core.pipeline.PipelineNodeConfig;
import com.powerjob.archive.core.pipeline.PipelineRepository;
import com.powerjob.archive.core.repository.DeliveryBatchRepository;
import com.powerjob.archive.core.repository.DeliveryEventRepository;
import com.powerjob.archive.core.repository.DeliveryRepository;
import com.powerjob.archive.core.repository.SourceDataRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class DeliveryBatchService {
    private static final Logger log = LoggerFactory.getLogger(DeliveryBatchService.class);
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper mapper;
    private final DeliveryRepository deliveries;
    private final DeliveryBatchRepository batches;
    private final SourceDataRepository sources;
    private final DeliveryEventRepository events;
    private final DeliveryProjectionService projections;
    private final PipelineRepository pipelines;
    private final PipelineNodeConfig configs;
    private final IngestSourceService ingestSources;
    private final OssClientFactory clients;
    private final FileTransferService files;
    private final ArchiveProperties properties;
    private final BatchPreparationLease preparationLease;

    public DeliveryBatchService(JdbcTemplate jdbc, TransactionTemplate transactions, ObjectMapper mapper,
                                DeliveryRepository deliveries, DeliveryBatchRepository batches, SourceDataRepository sources,
                                DeliveryEventRepository events, DeliveryProjectionService projections, PipelineRepository pipelines,
                                PipelineNodeConfig configs, IngestSourceService ingestSources, OssClientFactory clients,
                                FileTransferService files, ArchiveProperties properties, BatchPreparationLease preparationLease) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.mapper = mapper;
        this.deliveries = deliveries;
        this.batches = batches;
        this.sources = sources;
        this.events = events;
        this.projections = projections;
        this.pipelines = pipelines;
        this.configs = configs;
        this.ingestSources = ingestSources;
        this.clients = clients;
        this.files = files;
        this.properties = properties;
        this.preparationLease = preparationLease;
    }

    public DeliverySubmissionService.Submission create(BatchCommand command) {
        validate(command);
        var existing = deliveries.findBatchCreation(command.deliveryBatch());
        if (existing.isPresent()) return sameRequest(existing.get(), command);
        try {
            return transactions.execute(status -> {
                Resolved resolved = resolve(command);
                ObjectNode strategy = mapper.createObjectNode().put("schemaVersion", 1);
                strategy.putArray("targets");
                long id = jdbc.queryForObject("INSERT INTO delivery_submit(delivery_batch,source_id,pipeline_version_id," +
                                "delivery_date,cutoff_at,submitted_at,target_strategy,submission_type) VALUES(?,?,?,?,?,NULL,?::jsonb,'BATCH_CREATE') " +
                                "RETURNING delivery_id", Long.class, command.deliveryBatch(), resolved.sourceId(), resolved.pipelineVersionId(),
                        command.deliveryDate(), resolved.cutoffAt(), strategy.toString());
                events.append(id, null, null, null, null, "BATCH_CREATE_SUBMITTED", "INFO", null,
                        "OSS batch creation accepted", mapper.createObjectNode().put("deliveryId", id), "api", "batch-submitted");
                return new DeliverySubmissionService.Submission(id, "SUBMITTED", command.deliveryDate(), resolved.cutoffAt(),
                        "BATCH_CREATE", null);
            });
        } catch (DuplicateKeyException error) {
            return deliveries.findBatchCreation(command.deliveryBatch()).map(found -> sameRequest(found, command))
                    .orElseThrow(() -> error);
        }
    }

    public int prepare(long deliveryId) {
        // 通用调度的重复实例不能同时归档同一批次，取得准备租约后重新读取最新状态。
        return preparationLease.run(deliveryId, () -> prepareExclusive(deliveryId));
    }

    private int prepareExclusive(long deliveryId) {
        DeliverySubmit submit = deliveries.find(deliveryId).orElseThrow();
        if (!submit.batchCreation()) throw new IllegalArgumentException("Only BATCH_CREATE can archive OSS sources");
        if (submit.discoveryCompletedAt() != null) return batches.byBatch(deliveryId).size();
        deliveries.markDiscovering(deliveryId);
        PipelineDefinition pipeline = pipeline(submit.pipelineVersionId());
        BatchPlanningService.Limits limits = BatchPlanningService.limits(pipeline);
        List<BatchPlanningService.EntityWorker> workers = BatchPlanningService.entityWorkers(pipeline, deliveries);
        OssNodeConfig config = configs.oss(pipeline.nodes().stream().filter(node -> node.type().equals("oss.download")).findFirst()
                .orElseThrow(), true);
        SourceLocation location = sourceLocation(submit.sourceId());
        if (HistoryReconciliationManifest.identifies(location.prefix())) {
            return prepareReconciledHistory(submit, pipeline, limits, workers, config, location);
        }
        boolean configuredStreaming = streamsSourceContent(pipeline);
        Discovery discovery = discover(config, location, limits.maxPackageBytes());
        boolean streaming = configuredStreaming || discovery.requiresStreaming();
        List<ArchivedSource> archived = archiveAll(deliveryId, config, location, discovery.objects(), streaming);
        long distinctSourceCount = archived.stream().map(item -> item.source().dataId()).distinct().count();
        // 不同 OSS 对象名可能引用同一内容。拒绝该批计划，避免静默漏交或跨 FTP 重发。
        if (distinctSourceCount != archived.size()) {
            throw new IllegalArgumentException("Duplicate source SHA-256 in this batch; a source can be planned only once");
        }
        long sourceMaximum = limits.maxPackageBytes() * 95 / 100;
        List<List<Integer>> assignments = BatchPlanningService.planPackages(
                archived.stream().map(item -> item.source().sizeBytes()).toList(),
                new BatchPlanningService.Limits(sourceMaximum), limits.maxPackageBytes());
        List<BatchPlanningService.PlanningSlot> slots = BatchPlanningService.slots(assignments.size(), workers);
        transactions.executeWithoutResult(status -> {
            Map<String, Integer> distribution = new LinkedHashMap<>();
            for (int packageIndex = 0; packageIndex < assignments.size(); packageIndex++) {
                String newFileName = String.format("batch_%07d.tar.gz", packageIndex + 1);
                BatchPlanningService.PlanningSlot slot = slots.get(packageIndex);
                String distributionKey = slot.entity().entityCode() + "/" + slot.workerGroup();
                distribution.merge(distributionKey, 1, Integer::sum);
                int sourceSeq = 0;
                for (int sourceIndex : assignments.get(packageIndex)) {
                    ArchivedSource item = archived.get(sourceIndex);
                    batches.insertPlanned(deliveryId, item.source(), submit.deliveryBatch(), item.originalFileName(),
                            newFileName, ++sourceSeq, slot.entity().deliveryEntityId(), slot.entity().entityCode(),
                            slot.workerGroup(), item.sourceLocator());
                }
            }
            ObjectNode extension = mapper.createObjectNode().put("maxPackageBytes", limits.maxPackageBytes())
                    .put("sourceCount", archived.size())
                    .put("distinctSourceCount", distinctSourceCount)
                    .put("packageCount", 0).put("filteredOversizedCount", discovery.oversized().size());
            ArrayNode allocations = extension.putArray("allocations");
            distribution.forEach((key, count) -> allocations.addObject().put("entityWorker", key).put("packageCount", count));
            jdbc.update("UPDATE delivery_submit SET batch_extension=?::jsonb WHERE delivery_id=?", extension.toString(), deliveryId);
            long totalBytes = archived.stream().mapToLong(item -> item.source().sizeBytes()).sum();
            jdbc.update("UPDATE ingest_source SET previous_refresh_bytes=latest_refresh_bytes,latest_refresh_bytes=? WHERE source_id=?",
                    totalBytes, submit.sourceId());
            deliveries.markDiscoveryCompleted(deliveryId);
            events.append(deliveryId, null, null, null, null, "BATCH_PLANNED", "INFO", null,
                    "OSS sources archived and batch packages planned", extension, "worker", "batch-planned");
            projections.refresh(deliveryId);
        });
        for (OSSObjectSummary skipped : discovery.oversized()) {
            String sourceUri = "oss://" + location.bucket() + "/" + skipped.getKey();
            events.append(deliveryId, null, null, null, null, "SOURCE_FILTERED", "WARN", "PACKAGE_TOO_LARGE",
                    "Source package exceeds maxPackageBytes", mapper.createObjectNode().put("sourceUri", sourceUri)
                            .put("sizeBytes", skipped.getSize()).put("maxPackageBytes", limits.maxPackageBytes()), null,
                    "source-filtered-" + UUID.nameUUIDFromBytes(sourceUri.getBytes(StandardCharsets.UTF_8)));
        }
        log.info("OSS batch planned deliveryId={} deliveryBatch={} sources={} distinctSources={} packages={} oversized={} streamed={}",
                deliveryId, submit.deliveryBatch(), archived.size(),
                archived.stream().map(item -> item.source().dataId()).distinct().count(), assignments.size(),
                discovery.oversized().size(), streaming);
        return archived.size();
    }

    private static boolean streamsSourceContent(PipelineDefinition pipeline) {
        if (!pipeline.config().containsKey("sourceMaterialization")) {
            return false;
        }
        if ("STREAM_VERIFY".equals(pipeline.config().get("sourceMaterialization"))) {
            return true;
        }
        throw new IllegalArgumentException("Invalid archive-batch sourceMaterialization");
    }

    private int prepareReconciledHistory(DeliverySubmit submit, PipelineDefinition pipeline, BatchPlanningService.Limits limits,
                                         List<BatchPlanningService.EntityWorker> workers, OssNodeConfig config,
                                         SourceLocation location) {
        // 只允许已发布 Pipeline 指定的镜像桶使用受控入口。网络 I/O 仅限索引和分片，不占父单行锁。
        if (!location.bucket().equals(pipeline.config().get("reconciledSourceBucket"))) {
            throw new IllegalArgumentException("History reconciliation is not enabled for this bucket");
        }
        HistoryReconciliationManifest.Plan plan;
        OSS client = clients.create(config);
        try {
            plan = HistoryReconciliationManifest.read(mapper, location.prefix(), submit.deliveryBatch(),
                    limits.maxPackageBytes(), key -> {
                        var object = client.getObject(location.bucket(), key);
                        return object.getObjectContent();
                    });
        } catch (IOException error) {
            throw new IllegalStateException("Unable to read history reconciliation metadata", error);
        } finally {
            client.shutdown();
        }
        Map<String, BatchPlanningService.EntityWorker> routes = workers.stream().collect(
                Collectors.toUnmodifiableMap(worker -> worker.entity().entityCode(), Function.identity()));
        persistReconciledHistory(submit, limits, location, plan, routes);
        return plan.sourceCount();
    }

    private void persistReconciledHistory(DeliverySubmit submit, BatchPlanningService.Limits limits, SourceLocation location,
                                          HistoryReconciliationManifest.Plan plan,
                                          Map<String, BatchPlanningService.EntityWorker> routes) {
        // 所有分片在一次事务发布。来源数、既有归档身份和已占用检查任一不匹配，整张父单回滚。
        transactions.executeWithoutResult(status -> {
            projections.lockBatch(submit.deliveryId());
            ObjectNode extension = mapper.createObjectNode().put("maxPackageBytes", limits.maxPackageBytes())
                    .put("sourceCount", plan.sourceCount()).put("distinctSourceCount", plan.sourceCount())
                    .put("packageCount", 0).put("filteredOversizedCount", 0).put("historyReconciliation", true);
            Map<String, Integer> distribution = new LinkedHashMap<>();
            int packIndex = 0;
            long bytes = 0;
            for (List<HistoryReconciliationManifest.Pack> part : plan.parts()) {
                ArrayNode rows = mapper.createArrayNode();
                for (HistoryReconciliationManifest.Pack pack : part) {
                    var route = routes.get(pack.entityCode());
                    if (route == null || !route.workerGroup().equals(route.entity().workerGroup())) {
                        throw new IllegalArgumentException("History package targets an unsupported FTP route");
                    }
                    distribution.merge(pack.entityCode() + "/" + route.workerGroup(), 1, Integer::sum);
                    String name = String.format(java.util.Locale.ROOT, "batch_%07d.tar.gz", ++packIndex);
                    int seq = 0;
                    for (var source : pack.sources()) {
                        bytes += source.size();
                        rows.addObject().put("sha", source.sha256()).put("size_bytes", source.size())
                                .put("file_name", source.key().substring(source.key().lastIndexOf('/') + 1))
                                .put("pack_name", name).put("seq", ++seq)
                                .put("entity_id", route.entity().deliveryEntityId()).put("entity_code", pack.entityCode())
                                .put("worker_group", route.workerGroup()).putObject("locator").put("schemaVersion", 1)
                                .put("sourceUri", "oss://" + location.bucket() + "/" + source.key())
                                .put("sourceVersion", source.etag());
                    }
                }
                batches.insertReconciledPart(submit.deliveryId(), submit.deliveryBatch(), rows, plan.cutoff());
            }
            var allocations = extension.putArray("allocations");
            distribution.forEach((route, count) -> allocations.addObject().put("entityWorker", route).put("packageCount", count));
            jdbc.update("UPDATE delivery_submit SET batch_extension=?::jsonb WHERE delivery_id=?", extension.toString(), submit.deliveryId());
            jdbc.update("UPDATE ingest_source SET previous_refresh_bytes=latest_refresh_bytes,latest_refresh_bytes=? WHERE source_id=?",
                    bytes, submit.sourceId());
            deliveries.markDiscoveryCompleted(submit.deliveryId());
            events.append(submit.deliveryId(), null, null, null, null, "BATCH_PLANNED", "INFO", null,
                    "SHA-reconciled mirror sources planned; delivery verifies OSS bodies", extension, "worker", "batch-planned");
            projections.refresh(submit.deliveryId());
        });
    }

    private Discovery discover(OssNodeConfig config, SourceLocation location, long maxPackageBytes) {
        // 普通来源继续扫描前缀；精确清单只在同桶读取列出的对象，保留清单内的装箱顺序。
        OSS client = clients.create(config);
        List<SourceObject> objects = new ArrayList<>();
        List<OSSObjectSummary> oversized = new ArrayList<>();
        try {
            if (ArchiveSourceManifest.identifies(location.prefix())) {
                try (var manifest = client.getObject(location.bucket(), location.prefix())) {
                    List<ArchiveSourceManifest.Entry> entries = ArchiveSourceManifest.read(
                            mapper, manifest.getObjectContent(), maxPackageBytes);
                    return new Discovery(entries.stream().map(SourceObject::exact).toList(), List.of(),
                            entries.get(0).sha256() == null);
                } catch (IOException error) {
                    throw new IllegalArgumentException("Unable to read OSS source manifest", error);
                }
            }
            String continuation = null;
            do {
                var page = client.listObjectsV2(new ListObjectsV2Request(location.bucket()).withPrefix(location.prefix())
                        .withMaxKeys(1000).withContinuationToken(continuation));
                for (OSSObjectSummary object : page.getObjectSummaries()) {
                    if (!object.getKey().endsWith(".tar.gz") || object.getSize() <= 0) continue;
                    if (object.getSize() > maxPackageBytes) oversized.add(object);
                    else objects.add(SourceObject.listed(object));
                }
                continuation = page.getNextContinuationToken();
            } while (continuation != null && !continuation.isBlank());
            objects.sort(Comparator.comparing(SourceObject::key));
            oversized.sort(Comparator.comparing(OSSObjectSummary::getKey));
            return new Discovery(List.copyOf(objects), List.copyOf(oversized), false);
        } finally {
            client.shutdown();
        }
    }

    private List<ArchivedSource> archiveAll(long deliveryId, OssNodeConfig config, SourceLocation location,
                                            List<SourceObject> objects, boolean streaming) {
        // 并行核验不影响后续按清单/前缀顺序装箱；任一实际来源校验失败时不发布计划。
        int threads = Math.max(1, Math.min(properties.getPreparationDownloadThreads(), objects.size()));
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<ArchivedSource>> work = new ArrayList<>();
            for (SourceObject object : objects) work.add(() -> archive(deliveryId, config, location, object, streaming));
            List<ArchivedSource> result = new ArrayList<>(objects.size());
            for (var future : executor.invokeAll(work)) result.add(future.get());
            return List.copyOf(result);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Batch download interrupted", error);
        } catch (java.util.concurrent.ExecutionException error) {
            if (error.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IllegalStateException("Batch download failed", error.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    private ArchivedSource archive(long deliveryId, OssNodeConfig config, SourceLocation location,
                                   SourceObject object, boolean streaming) {
        // 流式准备只发布来源事实，执行组按本批定位回源；已有版本仍可在准备时生成自己的同机缓存。
        OSS client = clients.create(config);
        try {
            String fileName = Path.of(object.key()).getFileName().toString();
            String sha;
            String cachePath = null;
            if (streaming) {
                sha = archiveStream(client, location.bucket(), object);
            } else {
                String identity = "oss://" + location.bucket() + "/" + object.key() + "#" + object.version();
                Path destination = Path.of(properties.getWorkRoot(), "source-cache",
                        UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString(), fileName);
                sha = object.sha256() == null
                        ? downloadListed(client, location.bucket(), object, destination)
                        : downloadExact(files, client, location.bucket(), object, destination);
                cachePath = destination.toAbsolutePath().toString();
            }
            // 归档按 SHA 复用事实；执行时需要本次真实读取的位置而不是首见桶。
            var sourceInsert = sources.insertDiscovered(deliveryId,
                    new DiscoveredObject(location.bucket(), object.key(), object.version(), object.etag(), object.size(), sha,
                            cachePath));
            SourceData source = sources.findById(sourceInsert.dataId()).orElseThrow();
            return new ArchivedSource(source, fileName, sourceInsert.sourceLocator());
        } catch (RuntimeException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalStateException("Source OSS batch download failed", error);
        } finally {
            client.shutdown();
        }
    }

    static String archiveStream(OSS client, String bucket, SourceObject object) throws IOException {
        // 使用列表或清单的对象版本执行条件 GET。只有响应元数据和完整字节相符时才登记来源。
        GetObjectRequest request = new GetObjectRequest(bucket, object.key());
        if (!object.etag().isBlank()) request.setMatchingETagConstraints(List.of(object.etag()));
        try (var result = client.getObject(request)) {
            var metadata = result.getObjectMetadata();
            if (metadata.getContentLength() != object.size()) {
                throw new IllegalStateException("Streamed OSS source size mismatch");
            }
            String version = etag(metadata.getETag());
            if (object.etag().isBlank() && metadata.getLastModified() != null) {
                version = metadata.getLastModified().toInstant().toEpochMilli() + "-" + metadata.getContentLength();
            }
            if (!object.version().equals(version)) {
                throw new IllegalStateException("Streamed OSS source version mismatch");
            }
            String sha = hashSourceStream(result.getObjectContent(), object.size());
            if (object.sha256() != null && !object.sha256().equals(sha)) {
                throw new IllegalStateException("Streamed OSS source SHA-256 mismatch");
            }
            return sha;
        }
    }

    private static String hashSourceStream(InputStream input, long expectedSize) throws IOException {
        // 每条并行读取只保留一个固定缓冲区，超过声明长度立即停止并关闭对象。
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[64 * 1024];
            long size = 0;
            int read;
            while ((read = input.read(buffer)) != -1) {
                size += read;
                if (size > expectedSize) throw new IllegalStateException("Streamed OSS source exceeds expected size");
                digest.update(buffer, 0, read);
            }
            if (size != expectedSize) throw new IllegalStateException("Streamed OSS source is shorter than expected size");
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 unavailable", unavailable);
        }
    }

    private String downloadListed(OSS client, String bucket, SourceObject object, Path destination) throws IOException {
        // 普通发现仍按 URI/版本复用同机缓存，实际归档 SHA 由对应本地字节计算。
        if (!Files.isRegularFile(destination) || Files.size(destination) != object.size()) {
            try (var result = client.getObject(bucket, object.key())) {
                files.copyStream(result.getObjectContent(), destination);
            }
        }
        if (Files.size(destination) != object.size()) throw new IllegalStateException("Source OSS size mismatch");
        return files.sha256(destination);
    }

    static String downloadExact(FileTransferService files, OSS client, String bucket, SourceObject object, Path destination) throws IOException {
        // 真实 GET 必须匹配清单版本，失败字节只落到私有暂存，不能污染现有共享缓存。
        GetObjectRequest request = new GetObjectRequest(bucket, object.key());
        request.setMatchingETagConstraints(List.of(object.etag()));
        Files.createDirectories(destination.getParent());
        Path stage = Files.createTempFile(destination.getParent(), ".source-manifest-", ".tmp");
        try (var result = client.getObject(request)) {
            var metadata = result.getObjectMetadata();
            if (!etag(metadata.getETag()).equals(object.etag()) || metadata.getContentLength() != object.size()) {
                throw new IllegalStateException("OSS source manifest ETag or size mismatch");
            }
            files.copyStream(result.getObjectContent(), stage);
            if (Files.size(stage) != object.size() || !object.sha256().equals(files.sha256(stage))) {
                throw new IllegalStateException("OSS source manifest size or SHA-256 mismatch");
            }
            try {
                Files.move(stage, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException unavailable) {
                Files.move(stage, destination, StandardCopyOption.REPLACE_EXISTING);
            }
            return object.sha256();
        } finally {
            Files.deleteIfExists(stage);
        }
    }

    private static String etag(String value) {
        return value == null ? "" : value.replace("\"", "");
    }

    private DeliverySubmissionService.Submission sameRequest(DeliverySubmit existing, BatchCommand command) {
        String sourceUri = jdbc.queryForObject("SELECT oss_uri FROM ingest_source WHERE source_id=?", String.class, existing.sourceId());
        String pipelineCode = jdbc.queryForObject("SELECT p.pipeline_code FROM pipeline p JOIN pipeline_version pv ON p.pipeline_id=pv.pipeline_id " +
                "WHERE pv.pipeline_version_id=?", String.class, existing.pipelineVersionId());
        if (!existing.deliveryDate().equals(command.deliveryDate()) || !sourceUri.equals(command.ossUri())
                || !pipelineCode.equals(command.pipelineCode())) {
            throw new IdempotencyConflictException("deliveryBatch is already used by different batch creation parameters");
        }
        String status = existing.status();
        if ("BLOCKED".equals(status) && existing.discoveryCompletedAt() == null) {
            status = transactions.execute(transaction -> {
                int resumed = jdbc.update("UPDATE delivery_submit SET status='SUBMITTED',updated_at=now() " +
                        "WHERE delivery_id=? AND status='BLOCKED' AND discovery_completed_at IS NULL", existing.deliveryId());
                if (resumed == 1) {
                    events.append(existing.deliveryId(), null, null, null, null, "BATCH_CREATE_RESUMED", "INFO", null,
                            "Explicit identical batch request resumes failed discovery", mapper.createObjectNode()
                                    .put("deliveryId", existing.deliveryId()), "api",
                            "batch-resumed-" + existing.deliveryId() + "-" + UUID.randomUUID());
                }
                return resumed == 1 ? "SUBMITTED" : "BLOCKED";
            });
        }
        return new DeliverySubmissionService.Submission(existing.deliveryId(), status, existing.deliveryDate(),
                existing.cutoffAt(), existing.submissionType(), null);
    }

    private Resolved resolve(BatchCommand command) {
        long sourceId = ingestSources.resolve(command.ossUri());
        Integer available = jdbc.queryForObject("SELECT count(*) FROM ingest_source WHERE source_id=? AND availability_status='AVAILABLE'",
                Integer.class, sourceId);
        if (available != 1) throw new IllegalArgumentException("Source is unavailable");
        var row = jdbc.query("SELECT pv.pipeline_version_id,pv.definition::text FROM pipeline_version pv JOIN pipeline p ON p.pipeline_id=pv.pipeline_id " +
                        "WHERE p.pipeline_code=? AND p.pipeline_code='archive-batch' AND pv.status='PUBLISHED' ORDER BY pv.version_no DESC LIMIT 1",
                (rs, n) -> new PipelineRow(rs.getLong(1), rs.getString(2)), command.pipelineCode()).stream().findFirst()
                .orElseThrow(() -> new IllegalArgumentException("archive-batch has no published version"));
        PipelineDefinition pipeline;
        try {
            pipeline = pipelines.read(mapper.readTree(row.definition()));
        } catch (Exception error) {
            throw new IllegalArgumentException("Invalid archive-batch definition", error);
        }
        streamsSourceContent(pipeline);
        OffsetDateTime cutoff = cutoff(command.deliveryDate(), pipeline);
        return new Resolved(sourceId, row.id(), cutoff);
    }

    static OffsetDateTime cutoff(LocalDate deliveryDate, PipelineDefinition pipeline) {
        OffsetDateTime cutoff = deliveryDate.plusDays(1).atTime(LocalTime.parse(String.valueOf(
                        pipeline.config().getOrDefault("deliveryCutoffTime", "18:00:00"))))
                .atZone(ZoneId.of(String.valueOf(pipeline.config().getOrDefault("businessTimezone", "Asia/Shanghai")))).toOffsetDateTime();
        if (!cutoff.isAfter(OffsetDateTime.now())) throw new IllegalArgumentException("Pipeline delivery cutoff must be in the future");
        return cutoff;
    }

    private PipelineDefinition pipeline(long versionId) {
        try {
            return pipelines.read(mapper.readTree(jdbc.queryForObject("SELECT definition::text FROM pipeline_version WHERE pipeline_version_id=?",
                    String.class, versionId)));
        } catch (Exception error) {
            throw new IllegalArgumentException("Invalid batch PipelineVersion", error);
        }
    }

    private SourceLocation sourceLocation(long sourceId) {
        URI location = URI.create(jdbc.queryForObject("SELECT oss_uri FROM ingest_source WHERE source_id=?", String.class, sourceId));
        if (!"oss".equals(location.getScheme()) || location.getHost() == null || location.getUserInfo() != null
                || location.getQuery() != null || location.getFragment() != null) {
            throw new IllegalArgumentException("ingest_source must contain an unsigned oss://bucket/prefix URI");
        }
        return new SourceLocation(location.getHost(), location.getPath() == null ? "" : location.getPath().replaceFirst("^/", ""));
    }

    private static void validate(BatchCommand command) {
        if (command == null || blank(command.ossUri()) || blank(command.pipelineCode()) || blank(command.deliveryBatch())
                || command.deliveryBatch().length() > 128 || command.deliveryDate() == null) {
            throw new IllegalArgumentException("ossUri, pipelineCode, deliveryDate and deliveryBatch are required");
        }
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }

    public record BatchCommand(String ossUri, String pipelineCode, LocalDate deliveryDate, String deliveryBatch) {}
    private record PipelineRow(long id, String definition) {}
    private record Resolved(long sourceId, long pipelineVersionId, OffsetDateTime cutoffAt) {}
    private record SourceLocation(String bucket, String prefix) {}
    private record Discovery(List<SourceObject> objects, List<OSSObjectSummary> oversized, boolean requiresStreaming) {}
    record SourceObject(String key, long size, String etag, String version, String sha256) {
        private static SourceObject exact(ArchiveSourceManifest.Entry object) {
            return new SourceObject(object.key(), object.size(), object.etag(), object.etag(), object.sha256());
        }

        private static SourceObject listed(OSSObjectSummary object) {
            String etag = DeliveryBatchService.etag(object.getETag());
            String version = !etag.isBlank() ? etag : object.getLastModified().toInstant().toEpochMilli() + "-" + object.getSize();
            return new SourceObject(object.getKey(), object.getSize(), etag, version, null);
        }
    }
    private record ArchivedSource(SourceData source, String originalFileName, ObjectNode sourceLocator) {}
}
