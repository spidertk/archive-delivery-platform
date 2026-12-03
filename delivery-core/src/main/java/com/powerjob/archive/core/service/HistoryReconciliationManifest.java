package com.powerjob.archive.core.service;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;

/** 已对账镜像的控制清单只引用已归档 SHA，成品任务仍从镜像读取并核验真实字节。 */
final class HistoryReconciliationManifest {
    private static final Pattern CONTROL_KEY = Pattern.compile(
            "internal/\\.archive-control/history-recovery-([a-f0-9]{12})/history-recovery-\\1-june-0000\\.archive-sources\\.json");
    private static final Pattern PART = Pattern.compile("[0-9]{4}\\.archive-packages\\.json");
    private static final Pattern SHA = Pattern.compile("[a-f0-9]{64}");
    private static final Pattern OBJECT = Pattern.compile("internal/[A-Za-z0-9._/-]+/products/[A-Za-z0-9._-]+\\.tar\\.gz");
    private static final Pattern ETAG = Pattern.compile("[a-fA-F0-9]{32}(?:-[0-9]+)?");
    private static final int MAX_INDEX_BYTES = 256 * 1024;
    private static final int MAX_PART_BYTES = 4 * 1024 * 1024;
    private static final int MAX_SOURCES = 120_000;

    private HistoryReconciliationManifest() {}

    static boolean identifies(String key) {
        return CONTROL_KEY.matcher(key).matches();
    }

    static Plan read(ObjectMapper mapper, String key, String batch, long maximum, ObjectReader reader) throws IOException {
        // 控制地址、父单名与索引摘要绑定。分片按索引顺序读，任何缺项或重复来源均不能进入计划。
        var location = CONTROL_KEY.matcher(key);
        if (!location.matches() || !key.endsWith("/" + batch + ".archive-sources.json")) {
            throw new IllegalArgumentException("Reconciled source URI does not match the batch");
        }
        byte[] indexBytes = readBytes(reader, key, MAX_INDEX_BYTES);
        if (!sha(indexBytes).startsWith(location.group(1))) throw new IllegalArgumentException("History index SHA mismatch");
        JsonNode index = document(mapper, indexBytes, 5);
        OffsetDateTime cutoff = OffsetDateTime.parse(requiredText(index, "submittedSince", 40));
        if (cutoff.isAfter(OffsetDateTime.now())) throw new IllegalArgumentException("History comparison cutoff is in the future");
        int sourceCount = count(index, "sourceCount", MAX_SOURCES);
        int packageCount = count(index, "packageCount", sourceCount);
        JsonNode refs = array(index, "parts", 256);
        String prefix = key.substring(0, key.lastIndexOf('/') + 1);
        List<List<Pack>> groups = new ArrayList<>(refs.size());
        var seenParts = new HashSet<String>();
        var seenSources = new HashSet<String>();
        var seenKeys = new HashSet<String>();
        int totalPacks = 0;
        for (JsonNode ref : refs) {
            shape(ref, 2);
            String filename = requiredText(ref, "file", 60);
            String digest = requiredText(ref, "sha256", 64);
            if (!PART.matcher(filename).matches() || !seenParts.add(filename) || !SHA.matcher(digest).matches()) {
                throw new IllegalArgumentException("Invalid history part reference");
            }
            byte[] bytes = readBytes(reader, prefix + filename, MAX_PART_BYTES);
            if (!sha(bytes).equals(digest)) throw new IllegalArgumentException("History part SHA mismatch");
            List<Pack> packs = new ArrayList<>();
            for (JsonNode row : array(document(mapper, bytes, 2), "packages", 1024)) {
                Pack pack = readPack(row, maximum);
                for (Source source : pack.sources()) {
                    if (!seenSources.add(source.sha256()) || !seenKeys.add(source.key()) || seenSources.size() > sourceCount) {
                        throw new IllegalArgumentException("Duplicate or excess history source");
                    }
                }
                packs.add(pack);
            }
            totalPacks += packs.size();
            groups.add(List.copyOf(packs));
        }
        if (seenSources.size() != sourceCount || totalPacks != packageCount) {
            throw new IllegalArgumentException("History reconciliation counts do not match the sealed index");
        }
        return new Plan(cutoff, sourceCount, packageCount, List.copyOf(groups));
    }

    private static Pack readPack(JsonNode node, long maximum) {
        // 保留对账后的整包边界及有序原料。只有已符合原料硬上限的单件可以独自超过规划目标。
        shape(node, 2);
        String entity = requiredText(node, "entityCode", 64);
        JsonNode entries = array(node, "sources", MAX_SOURCES);
        List<Source> sources = new ArrayList<>(entries.size());
        long bytes = 0;
        for (JsonNode row : entries) {
            Source source = readSource(row, maximum);
            bytes += source.size();
            sources.add(source);
        }
        if (sources.size() > 1 && bytes > maximum * 95 / 100) {
            throw new IllegalArgumentException("History package exceeds the planning size");
        }
        return new Pack(entity, List.copyOf(sources));
    }

    private static Source readSource(JsonNode row, long maximum) {
        // 原料必须在同桶业务 products 目录，录入时复用原始摘要和镜像位置，控制对象不可充当原料。
        shape(row, 4);
        String key = requiredText(row, "objectKey", 1023);
        String etag = requiredText(row, "etag", 128);
        String hash = requiredText(row, "sha256", 64);
        JsonNode size = row.path("sizeBytes");
        if (!OBJECT.matcher(key).matches() || key.contains("//") || key.contains("..") || key.contains("/./")
                || key.startsWith("internal/.archive-control/") || !ETAG.matcher(etag).matches() || !SHA.matcher(hash).matches()
                || !size.isIntegralNumber() || !size.canConvertToLong() || size.longValue() <= 0 || size.longValue() > maximum) {
            throw new IllegalArgumentException("Invalid reconciled source metadata");
        }
        return new Source(key, size.longValue(), etag, hash);
    }

    private static byte[] readBytes(ObjectReader reader, String key, int max) throws IOException {
        try (InputStream input = reader.open(key)) {
            byte[] content = input.readNBytes(max + 1);
            if (content.length > max) throw new IllegalArgumentException("History manifest part exceeds its size limit");
            return content;
        }
    }

    private static JsonNode document(ObjectMapper mapper, byte[] bytes, int fields) throws IOException {
        JsonNode node = mapper.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes);
        shape(node, fields);
        if (!node.path("schemaVersion").isInt() || node.path("schemaVersion").intValue() != 1) {
            throw new IllegalArgumentException("Unsupported history manifest schema");
        }
        return node;
    }

    private static void shape(JsonNode node, int fields) {
        if (node == null || !node.isObject() || node.size() != fields) {
            throw new IllegalArgumentException("Unexpected fields in history manifest");
        }
    }

    private static JsonNode array(JsonNode node, String field, int limit) {
        JsonNode result = node.path(field);
        if (!result.isArray() || result.isEmpty() || result.size() > limit) throw new IllegalArgumentException("Invalid " + field);
        return result;
    }

    private static int count(JsonNode node, String field, int limit) {
        JsonNode value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 1 || value.intValue() > limit) {
            throw new IllegalArgumentException("Invalid " + field);
        }
        return value.intValue();
    }

    private static String requiredText(JsonNode node, String field, int limit) {
        String value = node.path(field).textValue();
        if (value == null || value.isBlank() || value.length() > limit) throw new IllegalArgumentException("Invalid " + field);
        return value;
    }

    private static String sha(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    @FunctionalInterface interface ObjectReader { InputStream open(String key) throws IOException; }
    record Plan(OffsetDateTime cutoff, int sourceCount, int packageCount, List<List<Pack>> parts) {}
    record Pack(String entityCode, List<Source> sources) {}
    record Source(String key, long size, String etag, String sha256) {}
}
