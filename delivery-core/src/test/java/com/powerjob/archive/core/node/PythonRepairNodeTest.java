package com.powerjob.archive.core.node;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.powerjob.archive.core.config.ArchiveProperties;
import com.powerjob.archive.core.domain.DeliveryEntity;
import com.powerjob.archive.core.domain.DeliverySubmit;
import com.powerjob.archive.core.domain.DeliveryTask;
import com.powerjob.archive.core.pipeline.NodeContext;
import com.powerjob.archive.core.pipeline.NodeDefinition;
import com.powerjob.archive.core.pipeline.PipelineDefinition;
import com.powerjob.archive.core.pipeline.PipelineNodeConfig;
import com.powerjob.archive.core.repository.DeliveryRepository;
import com.powerjob.archive.core.service.BatchPlanningService;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PythonRepairNodeTest {
    private static final String REQUEST_ID = "c9e1b610-acde-4d8e-851d-500cb134b791";
    private static final String PACKAGE_NAME = "batch_0000001.tar.gz";
    @TempDir Path temp;

    @ParameterizedTest
    @ValueSource(strings = {"jun", "june"})
    void realRepairUsesTaskCodeAfterEntityRename(String taskCode) throws Exception {
        // 目录实体保持同一 ID 且已改码；执行真实 Python 节点和解包，核对旧、新任务各自的包内身份。
        ObjectMapper mapper = new ObjectMapper();
        Path merged = Files.createDirectories(temp.resolve("merged"));
        Path request = Files.createDirectory(merged.resolve("request-1"));
        Files.writeString(request.resolve("metadata.json"), mapper.createObjectNode().put("requestId", REQUEST_ID)
                .put("providerCode", "source").put("requestTime", "2026-11-30T01:02:03.456Z").toString());
        Files.writeString(request.resolve("biz_request.json"), "{\"stream\":false}");
        Files.writeString(request.resolve("biz_response.json"), "{}");
        Path mergeManifest = Files.writeString(temp.resolve("merge-result.json"),
                "{\"members\":[{\"memberKey\":\"request-1\",\"originalPath\":\"request-1\"}]}");

        LocalDate date = LocalDate.parse("2026-11-30");
        OffsetDateTime cutoff = OffsetDateTime.parse("2026-12-01T02:00:00+08:00");
        DeliveryTask task = new DeliveryTask(7, 8, 10, taskCode, "group2", date, cutoff, PACKAGE_NAME, 100, 100,
                null, "repair", "RUNNING", "worker", null, 1, 0, null, null, null, PACKAGE_NAME, 1L);
        DeliveryEntity entity = new DeliveryEntity(10, "alibaba", "june", "June", "FTP", "root", "group2", null, true);
        DeliveryRepository deliveries = mock(DeliveryRepository.class);
        when(deliveries.find(task.deliveryId())).thenReturn(Optional.of(new DeliverySubmit(task.deliveryId(), "correction", 1, 2,
                date, cutoff, null, null, "PROCESSING", null, null, "BATCH_SUBMIT", 9L,
                mapper.createObjectNode().put("maxPackageBytes", 104_857_600L))));

        NodeDefinition repair = new NodeDefinition("repair", "python.repair", "REPAIR", "Repair", null,
                Map.of("gzipCompressLevel", 5));
        PipelineDefinition pipeline = new PipelineDefinition("archive-delivery", 1, Map.of(), Map.of(), List.of(
                new NodeDefinition("merge", "package.merge", "MERGE", "Merge", "repair", Map.of()), repair));
        PipelineNodeConfig configs = mock(PipelineNodeConfig.class);
        // 在测试私有目录执行真实脚本，Python 的导入缓存也随临时目录一起清理。
        Path scripts = Path.of("..", "nodes", "python");
        Path runtime = Files.createDirectory(temp.resolve("scripts"));
        Path script = Files.copy(scripts.resolve("archive_repair.py"), runtime.resolve("archive_repair.py"));
        Files.copy(scripts.resolve("legacy_fix_archive.py"), runtime.resolve("legacy_fix_archive.py"));
        when(configs.script(repair)).thenReturn(script.toString());
        ArchiveProperties properties = new ArchiveProperties();
        properties.setWorkRoot(temp.resolve("work").toString());
        NodeContext context = new NodeContext(task, null, List.of(), entity, repair, pipeline, 100, 1, "worker", Map.of(
                "merge", mapper.createObjectNode().put("workspacePath", merged.toString()).put("requestCount", 1)
                        .put("manifestPath", mergeManifest.toString())));

        var result = new PythonRepairNode(properties, deliveries, new BatchPlanningService(deliveries), configs, mapper)
                .execute(context);
        assertEquals(taskCode, result.inputLocator().required("entityCode").asText());
        assertEquals(taskCode, result.outputLocator().required("entityCode").asText());
        Path artifact = Path.of(result.outputLocator().required("localPath").asText());
        try (var tar = new TarArchiveInputStream(new GZIPInputStream(Files.newInputStream(artifact)))) {
            var member = tar.getNextEntry();
            while (member != null && !member.getName().equals("request-1/metadata.json")) {
                member = tar.getNextEntry();
            }
            assertNotNull(member);
            var metadata = mapper.readTree(tar.readAllBytes());
            assertEquals(taskCode, metadata.required("providerCode").asText());
            assertEquals(REQUEST_ID, metadata.required("requestId").asText());
        }
    }
}
