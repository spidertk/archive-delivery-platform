package com.powerjob.archive.core.service;

import com.aliyun.oss.OSS;
import com.aliyun.oss.model.GetObjectRequest;
import com.aliyun.oss.model.OSSObject;
import com.aliyun.oss.model.ObjectMetadata;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DeliveryBatchStreamingSourceTest {
    private static final String OBJECT_KEY = "internal/a.tar.gz";
    private static final String BUCKET = "known-source-bucket";
    private static final String ETAG = "ABCD-2";
    private static final String EXPECTED_SHA = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    @Test
    void hashesCompleteConditionalGetWithoutDestinationPath() throws IOException {
        // 新来源清单固定对象版本，只有完整响应才生成 SHA，读取结束释放 OSS 连接。
        var input = new ObservedStream("abc");
        OSS oss = mock(OSS.class);
        when(oss.getObject(any(GetObjectRequest.class))).thenReturn(response(ETAG, 3, input));

        assertThat(DeliveryBatchService.archiveStream(oss, BUCKET, source(3, null))).isEqualTo(EXPECTED_SHA);
        var request = ArgumentCaptor.forClass(GetObjectRequest.class);
        verify(oss).getObject(request.capture());
        assertThat(request.getValue().getBucketName()).isEqualTo(BUCKET);
        assertThat(request.getValue().getKey()).isEqualTo(OBJECT_KEY);
        assertThat(request.getValue().getMatchingETagConstraints()).containsExactly(ETAG);
        assertThat(input.closed).isTrue();
    }

    @Test
    void refusesChangedVersionShortAndLongStreamsOrDifferentExpectedDigest() {
        // 头部声明正确仍须检查实际 EOF 和完整 SHA，任何不一致均不能生成归档事实。
        OSS oss = mock(OSS.class);
        when(oss.getObject(any(GetObjectRequest.class))).thenReturn(
                response("changed", 3, new ObservedStream("abc")),
                response(ETAG, 3, new ObservedStream("ab")),
                response(ETAG, 3, new ObservedStream("abcd")),
                response(ETAG, 3, new ObservedStream("xyz")));
        assertThatThrownBy(() -> DeliveryBatchService.archiveStream(oss, BUCKET, source(3, null)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("version");
        assertThatThrownBy(() -> DeliveryBatchService.archiveStream(oss, BUCKET, source(3, null)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("shorter");
        assertThatThrownBy(() -> DeliveryBatchService.archiveStream(oss, BUCKET, source(3, null)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exceeds");
        assertThatThrownBy(() -> DeliveryBatchService.archiveStream(oss, BUCKET, source(3, EXPECTED_SHA)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("SHA-256");
    }

    @Test
    void verifiesTimestampAndSizeVersionForLegacyListingWithoutEtag() throws IOException {
        // 列表无 ETag 时，保留当前定位的修改时间及大小语义并核对真实响应。
        var lastModified = Date.from(Instant.parse("2026-12-03T08:00:00Z"));
        var source = new DeliveryBatchService.SourceObject(OBJECT_KEY, 3, "", lastModified.getTime() + "-3", EXPECTED_SHA);
        OSS oss = mock(OSS.class);
        var object = response("", 3, new ObservedStream("abc"));
        object.getObjectMetadata().setLastModified(lastModified);
        when(oss.getObject(any(GetObjectRequest.class))).thenReturn(object);

        assertThat(DeliveryBatchService.archiveStream(oss, BUCKET, source)).isEqualTo(EXPECTED_SHA);
    }

    private static DeliveryBatchService.SourceObject source(long size, String expectedSha) {
        return new DeliveryBatchService.SourceObject(OBJECT_KEY, size, ETAG, ETAG, expectedSha);
    }

    private static OSSObject response(String etag, long size, ObservedStream input) {
        var metadata = new ObjectMetadata();
        metadata.setContentLength(size);
        if (!etag.isEmpty()) metadata.setHeader("ETag", etag);
        var object = new OSSObject();
        object.setObjectMetadata(metadata);
        object.setObjectContent(input);
        return object;
    }

    private static class ObservedStream extends ByteArrayInputStream {
        private boolean closed;

        ObservedStream(String content) {
            super(content.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
