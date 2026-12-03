package com.powerjob.archive.core.service;

import com.aliyun.oss.OSS;
import com.aliyun.oss.model.GetObjectRequest;
import com.aliyun.oss.model.OSSObject;
import com.aliyun.oss.model.ObjectMetadata;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DeliveryBatchSourceManifestTest {
    private static final String FIRST_SHA = "a".repeat(64);
    private static final String SECOND_SHA = "b".repeat(64);
    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir Path temporary;

    @Test
    void keepsExplicitManifestOrderingAndVersion() throws IOException {
        // 清单顺序可以不同于 OSS 前缀的排序，后续按提供顺序规划来源包。
        var sources = parse(entries(entry("internal/b.tar.gz", 98, "0123-2", FIRST_SHA),
                entry("internal/a.tar.gz", 3, "ABC", SECOND_SHA)), 100);
        assertThat(sources).containsExactly(
                new ArchiveSourceManifest.Entry("internal/b.tar.gz", 98, "0123-2", FIRST_SHA),
                new ArchiveSourceManifest.Entry("internal/a.tar.gz", 3, "ABC", SECOND_SHA));
    }

    @Test
    void refusesCrossBucketTraversalDuplicateAndOversizedObjects() {
        // 任何非法项都应停止整份精确来源清单，避免遗漏、扩大或重复交付。
        String good = entry("internal/a.tar.gz", 12, "ABC", FIRST_SHA);
        assertThrows(IllegalArgumentException.class, () -> parse(entries(entry("oss://other/a.tar.gz", 2, "A", SECOND_SHA)), 100));
        assertThrows(IllegalArgumentException.class, () -> parse(entries(entry("internal/../a.tar.gz", 2, "A", SECOND_SHA)), 100));
        assertThrows(IllegalArgumentException.class, () -> parse(entries(entry("internal/a.tar.gz", 101, "A", SECOND_SHA)), 100));
        assertThrows(IllegalArgumentException.class, () -> parse(entries(good, entry("internal/a.tar.gz", 12, "A", SECOND_SHA)), 100));
        assertThrows(IllegalArgumentException.class, () -> parse(entries(good, entry("internal/b.tar.gz", 12, "A", FIRST_SHA)), 100));
        assertThrows(IllegalArgumentException.class, () -> parse(entries(good.replace("\"etag\":", "\"signature\":")), 100));
        assertThrows(JsonProcessingException.class, () -> parse(entries(good.replace("\"etag\":", "\"etag\":\"ABCD\",\"etag\":")), 100));
    }

    @Test
    void acceptsVersionTwoInventoryWithoutAnUnverifiedSha() throws IOException {
        // V2 清单只冻结前缀、对象版本和大小，流式归档负责计算内容 SHA。
        String inventory = """
                {"schemaVersion":2,"sourcePrefix":"internal/products/","sources":[
                  {"objectKey":"internal/products/b.tar.gz","sizeBytes":11,"etag":"B-2"},
                  {"objectKey":"internal/products/a.tar.gz","sizeBytes":12,"etag":"A"}
                ]}
                """;
        assertThat(parse(inventory, 100)).containsExactly(
                new ArchiveSourceManifest.Entry("internal/products/b.tar.gz", 11, "B-2", null),
                new ArchiveSourceManifest.Entry("internal/products/a.tar.gz", 12, "A", null));
        assertThrows(IllegalArgumentException.class,
                () -> parse(inventory.replace("internal/products/b.tar.gz", "internal/products-other/b.tar.gz"), 100));
        assertThrows(IllegalArgumentException.class,
                () -> parse(inventory.replace("internal/products/b.tar.gz", "internal/products/a.tar.gz"), 100));
        assertThrows(IllegalArgumentException.class,
                () -> parse(inventory.replace("\"etag\":\"A\"", "\"etag\":\"A\",\"sha256\":\"" + FIRST_SHA + "\""), 100));
    }

    @Test
    void publishesCacheOnlyAfterConditionalGetAndCompleteByteVerification() throws IOException {
        // 共享缓存即使已有旧副本，也必须有本次实际 GET 的匹配版本和内容证据。
        var files = new FileTransferService();
        var source = Files.writeString(temporary.resolve("expected"), "exact-object");
        var target = Files.writeString(temporary.resolve("target"), "previous-cache");
        var object = new DeliveryBatchService.SourceObject("internal/a.tar.gz", Files.size(source), "ABCD-2", "ABCD-2", files.sha256(source));
        OSS oss = mock(OSS.class);
        when(oss.getObject(any(GetObjectRequest.class))).thenReturn(result("ABCD-2", "exact-object"));

        assertThat(DeliveryBatchService.downloadExact(files, oss, "known-source-bucket", object, target)).isEqualTo(object.sha256());
        assertThat(Files.readString(target)).isEqualTo("exact-object");
        var request = ArgumentCaptor.forClass(GetObjectRequest.class);
        verify(oss).getObject(request.capture());
        assertThat(request.getValue().getBucketName()).isEqualTo("known-source-bucket");
        assertThat(request.getValue().getKey()).isEqualTo(object.key());
        assertThat(request.getValue().getMatchingETagConstraints()).containsExactly(object.etag());
    }

    @Test
    void invalidResponseDoesNotReplaceSharedCacheOrLeaveStagingFiles() throws IOException {
        // 大小匹配但错误 SHA，或响应版本改变，均不可写成后续任务可复用的缓存。
        var files = new FileTransferService();
        var target = Files.writeString(temporary.resolve("target"), "exact-object");
        var object = new DeliveryBatchService.SourceObject("internal/a.tar.gz", Files.size(target), "ABCD-2", "ABCD-2", files.sha256(target));
        OSS oss = mock(OSS.class);
        when(oss.getObject(any(GetObjectRequest.class))).thenReturn(result("ABCD-2", "wrong-object"), result("NEW-2", "exact-object"));
        assertThrows(IllegalStateException.class, () -> DeliveryBatchService.downloadExact(files, oss, "known-source-bucket", object, target));
        assertThrows(IllegalStateException.class, () -> DeliveryBatchService.downloadExact(files, oss, "known-source-bucket", object, target));
        assertThat(Files.readString(target)).isEqualTo("exact-object");
        try (var filesLeft = Files.list(temporary)) {
            assertThat(filesLeft.toList()).containsExactly(target);
        }
    }

    private List<ArchiveSourceManifest.Entry> parse(String json, long max) throws IOException {
        return ArchiveSourceManifest.read(mapper, new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), max);
    }

    private static String entries(String... entries) {
        return "{\"schemaVersion\":1,\"sources\":[" + String.join(",", entries) + "]}";
    }

    private static String entry(String key, long size, String etag, String sha) {
        return "{\"objectKey\":\"%s\",\"sizeBytes\":%d,\"etag\":\"%s\",\"sha256\":\"%s\"}".formatted(key, size, etag, sha);
    }

    private static OSSObject result(String etag, String body) {
        // 构建仅包含真实代码读取的 OSS 元数据和对象流，测试本地缓存提交边界。
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        var metadata = new ObjectMetadata();
        metadata.setContentLength(bytes.length);
        metadata.setHeader("ETag", etag);
        var response = new OSSObject();
        response.setObjectMetadata(metadata);
        response.setObjectContent(new ByteArrayInputStream(bytes));
        return response;
    }
}
