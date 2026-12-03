package com.powerjob.archive.core.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HistoryReconciliationManifestTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void readsOnlyMetadataAndKeepsThePackageAndOwnerOrder() throws Exception {
        // 让测试 reader 只能访问三份控制对象，显式验证没有读取任何原料包。
        var fixture = fixture(part("june-3", "a", "b"), part("june", "c"), 3);
        List<String> readKeys = new ArrayList<>();
        var plan = HistoryReconciliationManifest.read(mapper, fixture.key(), fixture.batch(), 100, key -> {
            readKeys.add(key);
            return new ByteArrayInputStream(fixture.objects().get(key));
        });
        assertThat(plan.packageCount()).isEqualTo(2);
        assertThat(plan.sourceCount()).isEqualTo(3);
        assertThat(plan.parts().get(0).get(0).entityCode()).isEqualTo("june-3");
        assertThat(plan.parts().get(0).get(0).sources()).extracting(HistoryReconciliationManifest.Source::sha256)
                .containsExactly("a".repeat(64), "b".repeat(64));
        assertThat(readKeys).containsExactlyElementsOf(fixture.objects().keySet());
    }

    @Test
    void rejectsDuplicateSourceAcrossPartsAndChangedPartContent() throws Exception {
        // 分片之间仍须按内容全局唯一。缺少匹配摘要的替换对象也不能进入批次。
        var duplicate = fixture(part("june-3", "a"), part("june", "a"), 2);
        assertThrows(IllegalArgumentException.class, () -> parse(duplicate));
        var changed = fixture(part("june-3", "a"), part("june", "c"), 2);
        String last = changed.objects().keySet().stream().reduce((a, b) -> b).orElseThrow();
        changed.objects().put(last, part("june-1", "c"));
        assertThrows(IllegalArgumentException.class, () -> parse(changed));
    }

    private void parse(Fixture fixture) throws Exception {
        HistoryReconciliationManifest.read(mapper, fixture.key(), fixture.batch(), 100,
                key -> new ByteArrayInputStream(fixture.objects().get(key)));
    }

    private Fixture fixture(byte[] first, byte[] second, int count) throws Exception {
        // 索引用真实摘要命名，分片用完整摘要绑定。
        byte[] index = mapper.writeValueAsBytes(Map.of("schemaVersion", 1, "sourceCount", count, "packageCount", 2,
                "submittedSince", "2020-11-30T00:00:00+08:00", "parts", List.of(
                        Map.of("file", "0001.archive-packages.json", "sha256", sha(first)),
                        Map.of("file", "0002.archive-packages.json", "sha256", sha(second)))));
        String id = sha(index).substring(0, 12);
        String prefix = "internal/.archive-control/history-recovery-" + id + "/";
        String batch = "history-recovery-" + id + "-june-0000";
        String key = prefix + batch + ".archive-sources.json";
        var objects = new LinkedHashMap<String, byte[]>();
        objects.put(key, index);
        objects.put(prefix + "0001.archive-packages.json", first);
        objects.put(prefix + "0002.archive-packages.json", second);
        return new Fixture(key, batch, objects);
    }

    private byte[] part(String entity, String... names) throws Exception {
        var sources = java.util.Arrays.stream(names).map(name -> Map.of("objectKey", "internal/raw/products/" + name + ".tar.gz",
                "sha256", name.repeat(64), "sizeBytes", 10, "etag", "a".repeat(32))).toList();
        return mapper.writeValueAsBytes(Map.of("schemaVersion", 1, "packages", List.of(Map.of("entityCode", entity, "sources", sources))));
    }

    private String sha(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private record Fixture(String key, String batch, Map<String, byte[]> objects) {}
}
