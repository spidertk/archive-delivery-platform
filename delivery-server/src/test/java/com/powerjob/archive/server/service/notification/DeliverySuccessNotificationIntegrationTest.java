package com.powerjob.archive.server.service.notification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.powerjob.archive.core.domain.DeliveryTask;
import com.powerjob.archive.core.domain.SourceData;
import com.powerjob.archive.core.pipeline.NodeDefinition;
import com.powerjob.archive.core.pipeline.SourceDataPatch;
import com.powerjob.archive.core.repository.DeliveryBatchRepository;
import com.powerjob.archive.core.repository.DeliveryNodeRepository;
import com.powerjob.archive.core.repository.DeliveryRepository;
import com.powerjob.archive.core.repository.DeliveryTaskRepository;
import com.powerjob.archive.core.repository.SourceDataRepository;
import com.powerjob.archive.core.service.DeliveryProjectionService;
import com.powerjob.archive.core.service.DeliveryRolloverService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "archive.ingest-monitor.enabled=false",
        "archive.ingest-monitor.webhook-url=" + DeliverySuccessNotificationIntegrationTest.WEBHOOK})
@Testcontainers(disabledWithoutDocker = true)
class DeliverySuccessNotificationIntegrationTest {
    static final String WEBHOOK = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test-robot-credential";
    private static final String API = "/api/v1/delivery-notifications/success";
    private static final AtomicInteger ENTITY_GROUPS = new AtomicInteger();
    private static final String FINAL_SHA = "a".repeat(64);

    @Container static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("archive_delivery").withUsername("archive").withPassword("archive_local");

    @DynamicPropertySource static void database(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", postgres::getJdbcUrl);
        properties.add("spring.datasource.username", postgres::getUsername);
        properties.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired TestRestTemplate http;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper mapper;
    @Autowired TransactionTemplate transactions;
    @Autowired DeliveryProjectionService projections;
    @Autowired DeliveryRolloverService rollovers;
    @Autowired DeliveryRepository deliveries;
    @Autowired DeliveryTaskRepository tasks;
    @Autowired DeliveryNodeRepository nodes;
    @Autowired DeliveryBatchRepository packages;
    @Autowired SourceDataRepository sources;
    @MockBean WeComWebhookClient webhook;

    @Test void manualRangeIncludesRolloverAndSummarizesVerifiedFactsOnce() throws Exception {
        // 第二批原计划在区间之外，跨日后按有效任务的日期参与门禁和汇总；复用的原始文件仅计一次。
        LocalDate first = LocalDate.of(2031, 5, 1);
        LocalDate last = first.plusDays(1);
        long original = batch(first, "paired");
        long rollover = batch(first.minusDays(2), "recovery");
        var shared = source(original, 50_000_000);
        var firstPackage = prepare(original, "jun", List.of(shared, source(original, 30_000_000)));
        var oldPackage = prepare(rollover, "jun-2", List.of(shared));
        assertEquals(1, rollovers.rolloverDelivery(oldPackage.deliveryId(), oldPackage.deliveryDate(), last, "local fixture", "test"));
        var nextPackage = tasks.byDelivery(oldPackage.deliveryId()).stream()
                .filter(task -> task.deliveryDate().equals(last)).findFirst().orElseThrow();
        complete(firstPackage, 20_000_000, FINAL_SHA, OffsetDateTime.parse("2031-05-02T00:07:42+08:00"));
        var blocked = post(first, last);
        assertEquals(409, blocked.getStatusCodeValue());
        assertEquals("DELIVERIES_INCOMPLETE", blocked.getBody().path("code").asText());
        assertEquals(rollover, blocked.getBody().path("incompleteBatchIds").get(0).asLong());
        verifyNoInteractions(webhook);

        complete(nextPackage, 33_000_000, FINAL_SHA, OffsetDateTime.parse("2031-05-03T00:07:42+08:00"));
        verifyNoInteractions(webhook);
        var result = post(first, last);
        assertEquals(200, result.getStatusCodeValue());
        assertEquals("SENT", result.getBody().path("status").asText());
        assertEquals(2, result.getBody().path("deliveryDayCount").asInt());
        assertEquals(2, result.getBody().path("batchCount").asInt());
        assertEquals(2, result.getBody().path("submissionCount").asInt());
        assertEquals(2, result.getBody().path("packageCount").asInt());
        assertEquals(53_000_000, result.getBody().path("artifactBytes").asLong());
        assertEquals(2, result.getBody().path("sourceCount").asInt());
        assertEquals(80_000_000, result.getBody().path("sourceBytes").asLong());
        assertFalse(result.getBody().toString().contains("test-robot-credential"));

        var resent = post(first, last);
        assertEquals("ALREADY_SENT", resent.getBody().path("status").asText());
        assertEquals(result.getBody().path("sentAt"), resent.getBody().path("sentAt"));
        var payload = ArgumentCaptor.forClass(String.class);
        verify(webhook, times(1)).send(eq(WEBHOOK), payload.capture());
        var json = mapper.readTree(payload.getValue());
        assertEquals("markdown", json.path("msgtype").asText());
        String report = json.path("markdown").path("content").asText();
        assertEquals("""
                ## 交付完成

                **2031 年 5 月 1 日 至 5 月 2 日**（北京时间）

                合计 **0.05 GB** · 2 包

                ### 5 月 1 日

                **0.02 GB** · 1 包

                > jun　**0.02 GB** · 1 包

                ### 5 月 2 日

                **0.03 GB** · 1 包

                > jun-2　**0.03 GB** · 1 包

                最晚完成 2031-05-03 00:07
                """.stripTrailing(), report);
    }

    @Test void rejectsEmptyDatesAndInconsistentReadback() {
        // 聚合完成状态仍须和真实形状的 OSS/FTP 节点事实对账，错误读回不能送到群。
        LocalDate day = LocalDate.of(2031, 6, 1);
        assertEquals(400, post(day.plusDays(1), day).getStatusCodeValue());
        assertEquals(404, post(day, day).getStatusCodeValue());
        long batch = batch(day, "mismatch");
        var task = prepare(batch, "jun", List.of(source(batch, 30_000_000)));
        complete(task, 21_000_000, "b".repeat(64), OffsetDateTime.parse("2031-06-01T12:00:00+08:00"));
        var result = post(day, day);
        assertEquals(409, result.getStatusCodeValue());
        assertEquals("VERIFICATION_MISMATCH", result.getBody().path("code").asText());
        verifyNoInteractions(webhook);
    }

    @Test void rejectionAllowsAManualRetryAndOnlyOneConcurrentCallerPosts() throws Exception {
        // 企业微信明确拒绝时没有送达回执，第二次手动请求获得发送权，并发第三次必须看到占位。
        LocalDate day = LocalDate.of(2031, 7, 1);
        long batch = batch(day, "retry");
        var task = prepare(batch, "jun", List.of(source(batch, 31_000_000)));
        complete(task, 21_000_000, FINAL_SHA, OffsetDateTime.parse("2031-07-01T12:00:00+08:00"));
        var inFlight = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        doThrow(new WeComWebhookClient.DeliveryFailure(200, 93000)).doAnswer(invocation -> {
            inFlight.countDown();
            if (!finish.await(10, TimeUnit.SECONDS)) throw new AssertionError("Timed out waiting to acknowledge");
            return null;
        }).when(webhook).send(eq(WEBHOOK), anyString());
        var rejected = post(day, day);
        assertEquals(502, rejected.getStatusCodeValue());
        assertEquals("WECOM_NOT_ACKNOWLEDGED", rejected.getBody().path("code").asText());
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM delivery_success_notification WHERE start_date=? AND sent_at IS NOT NULL",
                Integer.class, day));

        var executor = Executors.newSingleThreadExecutor();
        try {
            var retry = executor.submit(() -> post(day, day));
            assertTrue(inFlight.await(5, TimeUnit.SECONDS));
            var conflict = post(day, day);
            assertEquals(409, conflict.getStatusCodeValue());
            assertEquals("NOTIFICATION_IN_PROGRESS", conflict.getBody().path("code").asText());
            finish.countDown();
            assertEquals("SENT", retry.get(5, TimeUnit.SECONDS).getBody().path("status").asText());
        } finally {
            finish.countDown();
            executor.shutdownNow();
        }
        verify(webhook, times(2)).send(eq(WEBHOOK), anyString());
    }

    private ResponseEntity<JsonNode> post(LocalDate first, LocalDate last) {
        return http.postForEntity(API, Map.of("startDate", first.toString(), "endDate", last.toString()), JsonNode.class);
    }

    private long batch(LocalDate date, String code) {
        // 建立纯本地批次及待领计划，成品状态由正常投影从任务终态生成。
        long sourceId = jdbc.queryForObject("""
                INSERT INTO ingest_source(oss_uri,channel_code,oss_type) VALUES(?,'test','ALIBABA_CLOUD') RETURNING source_id
                """, Long.class, "oss://source-bucket/" + code + "/");
        return jdbc.queryForObject("""
                INSERT INTO delivery_submit(delivery_batch,source_id,pipeline_version_id,delivery_date,cutoff_at,
                    submitted_at,target_strategy,submission_type,batch_extension)
                VALUES(?,?,2,?,?,NULL,'{"schemaVersion":1,"targets":[]}','BATCH_CREATE','{"maxPackageBytes":104857600}') RETURNING delivery_id
                """, Long.class, code, sourceId, date, date.plusDays(1).atTime(18, 0).atOffset(java.time.ZoneOffset.ofHours(8)));
    }

    private SourceData source(long batch, long bytes) {
        // 合成压缩包事实只用于本地数据库门禁，未进行对象存储或 FTP 写入。
        String name = "source-" + bytes + ".tar.gz";
        String sha = String.format("%032x%032x", batch, bytes);
        var artifact = mapper.createObjectNode().put("artifactSeq", 1).put("originalFileName", name).put("newFileName", name)
                .put("sizeBytes", bytes).put("sha256", sha).put("token", 0);
        artifact.putObject("file_mapping");
        long id = jdbc.queryForObject("""
                INSERT INTO source_data(delivery_id,original_file_name,original_locator,size_bytes,token_count,sha256,unique_key,artifact)
                VALUES(?,?,jsonb_build_object('sourceUri',?::text,'sourceVersion','1'),?,0,?,?,?::jsonb) RETURNING data_id
                """, Long.class, batch, name, "oss://source-bucket/" + batch + "/" + name, bytes, sha, sha, artifact.toString());
        return sources.findById(id).orElseThrow();
    }

    private DeliveryTask prepare(long batch, String entity, List<SourceData> sourceFiles) {
        // 每个测试包使用独立执行组，使用实际仓储领取整包、分配 FTP 序号并刷新聚合。
        String group = "report-" + ENTITY_GROUPS.incrementAndGet();
        long entityId = jdbc.queryForObject("""
                INSERT INTO delivery_entity(vendor_code,entity_code,entity_name,protocol,account_name,worker_group,endpoint_locator)
                VALUES(?,?,'Test FTP','FTP','fixture',?,'{"host":"localhost","rootPath":"/"}') RETURNING delivery_entity_id
                """, Long.class, group, entity, group);
        String name = "batch_0000001.tar.gz";
        String code = deliveries.find(batch).orElseThrow().deliveryBatch();
        int sequence = 0;
        for (var source : sourceFiles) {
            packages.insertPlanned(batch, source, code, source.originalFileName(), name, ++sequence, entityId, entity, group, null);
        }
        deliveries.markDiscoveryCompleted(batch);
        long delivery = jdbc.queryForObject("""
                INSERT INTO delivery_submit(delivery_batch,source_id,pipeline_version_id,delivery_date,cutoff_at,
                    target_strategy,submission_type,batch_delivery_id,batch_extension)
                SELECT delivery_batch,source_id,1,delivery_date,cutoff_at,'{"schemaVersion":1,"targets":[{"targetCount":1}]}',
                    'BATCH_SUBMIT',delivery_id,batch_extension FROM delivery_submit WHERE delivery_id=? RETURNING delivery_id
                """, Long.class, batch);
        var planned = packages.availablePackages(batch, entityId, 1).get(0);
        long taskId = tasks.createPlanned(deliveries.find(delivery).orElseThrow(), planned, deliveries.entity(entityId), "sourceDownload");
        deliveries.markDiscoveryCompleted(delivery);
        projections.refresh(delivery);
        return tasks.findById(taskId).orElseThrow();
    }

    private void complete(DeliveryTask task, long bytes, String ftpSha, OffsetDateTime completed) {
        // 用仓储结果和已知完成时刻模拟流水线外部边界，仅在隔离 PostgreSQL 中构造测试事实。
        var claimed = tasks.claimNext("fixture", task.workerGroup(), 1, 900).orElseThrow();
        assertEquals(task.taskId(), claimed.taskId());
        transactions.executeWithoutResult(status -> {
            projections.lockBatch(task.deliveryId());
            String path = task.deliveryId() + "/" + task.ftpFileName();
            verifyNode(claimed, "targetUpload", "oss.upload", "oss://target-bucket/" + path, bytes, FINAL_SHA);
            verifyNode(claimed, "ftpDownloadVerify", "ftp.download-verify", "ftp://fixture/" + path, bytes, ftpSha);
            tasks.complete(task.taskId(), claimed.fence(), "fixture", "ftpDownloadVerify", new SourceDataPatch(null, null, bytes, null), true);
            jdbc.update("UPDATE delivery_task SET completed_at=? WHERE task_id=?", completed, task.taskId());
            projections.refresh(task.deliveryId());
        });
    }

    private void verifyNode(DeliveryTask task, String id, String type, String uri, long bytes, String sha) {
        long node = nodes.start(task, new NodeDefinition(id, type, "VERIFY", id, null, Map.of()), "fixture");
        nodes.finish(node, "SUCCEEDED", null, mapper.createObjectNode().put("nodeId", id).put("uri", uri)
                .put("sizeBytes", bytes).put("sha256", sha), null, null);
    }
}
