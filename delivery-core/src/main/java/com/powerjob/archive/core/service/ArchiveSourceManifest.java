package com.powerjob.archive.core.service;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

/** 精确来源清单仅包含同桶对象的内容与版本事实，可供批次节点和只读预检共同验证。 */
public final class ArchiveSourceManifest {
    private static final String SUFFIX = ".archive-sources.json";
    private static final int MAX_BYTES = 8 * 1024 * 1024;

    private ArchiveSourceManifest() {}

    public static boolean identifies(String key) {
        return key.endsWith(SUFFIX);
    }

    public static List<Entry> read(ObjectMapper mapper, InputStream content, long maxPackageBytes) throws IOException {
        // 先限制输入体积，再验证完整白名单，任何非法项都不能悄悄缩小交付范围。
        byte[] bytes = content.readNBytes(MAX_BYTES + 1);
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("OSS source manifest exceeds 8 MiB");
        JsonNode manifest = mapper.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes);
        if (manifest == null || !manifest.isObject() || !manifest.path("schemaVersion").isInt()
                || !manifest.path("sources").isArray() || manifest.path("sources").isEmpty()) {
            throw new IllegalArgumentException("Invalid OSS source manifest schema");
        }
        int version = manifest.path("schemaVersion").intValue();
        String prefix = manifest.path("sourcePrefix").textValue();
        boolean streamed = version == 2;
        boolean validSchema = (version == 1 && manifest.size() == 2)
                || (streamed && manifest.size() == 3 && safePrefix(prefix));
        if (!validSchema) {
            throw new IllegalArgumentException("Invalid OSS source manifest schema");
        }
        List<Entry> sources = new ArrayList<>();
        var keys = new HashSet<String>();
        var hashes = new HashSet<String>();
        for (JsonNode entry : manifest.path("sources")) {
            String key = entry.path("objectKey").textValue();
            JsonNode size = entry.path("sizeBytes");
            String etag = entry.path("etag").textValue();
            String sha = entry.path("sha256").textValue();
            // 版本 2 冻结单一来源前缀的对象和 ETag，完整条件 GET 后才登记实际 SHA。
            if (!entry.isObject() || entry.size() != (streamed ? 3 : 4) || !safeObjectKey(key)
                    || (streamed && !key.startsWith(prefix))
                    || !size.isIntegralNumber() || !size.canConvertToLong() || size.longValue() <= 0 || size.longValue() > maxPackageBytes
                    || etag == null || !etag.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
                    || (!streamed && (sha == null || !sha.matches("[0-9a-f]{64}")))) {
                throw new IllegalArgumentException("Invalid object in OSS source manifest");
            }
            if (!keys.add(key) || (!streamed && !hashes.add(sha))) {
                throw new IllegalArgumentException("Duplicate object in OSS source manifest");
            }
            sources.add(new Entry(key, size.longValue(), etag, sha));
        }
        return List.copyOf(sources);
    }

    private static boolean safeObjectKey(String key) {
        return key != null && key.endsWith(".tar.gz") && safePath(key);
    }

    private static boolean safePrefix(String key) {
        return key != null && key.endsWith("/") && safePath(key.substring(0, key.length() - 1));
    }

    private static boolean safePath(String key) {
        return key.length() <= 1023
                && key.matches("[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*")
                && Arrays.stream(key.split("/")).noneMatch(part -> part.equals(".") || part.equals(".."));
    }

    public record Entry(String key, long size, String etag, String sha256) {}
}
