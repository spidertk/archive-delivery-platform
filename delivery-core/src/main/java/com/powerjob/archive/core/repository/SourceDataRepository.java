package com.powerjob.archive.core.repository;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.powerjob.archive.core.domain.DiscoveredObject;
import com.powerjob.archive.core.domain.SourceData;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public class SourceDataRepository {
    private static final String BATCH_SOURCE_COLUMNS = "sd.data_id,sd.delivery_id,sd.original_file_name," +
            "CASE WHEN b.qualified_request_namespace IS NOT NULL THEN b.qualified_request_namespace " +
            "WHEN b.source_locator IS NULL THEN sd.request_namespace ELSE '' END AS request_namespace," +
            "COALESCE(b.source_locator,sd.original_locator) AS original_locator,sd.output_locator," +
            "CASE WHEN b.qualified_request_namespace IS NOT NULL THEN 'QUALIFIED' " +
            "WHEN b.source_locator IS NULL THEN sd.qualification ELSE 'PENDING' END AS qualification," +
            "sd.filter_rule_code,sd.filter_reason,sd.affected_count,sd.size_bytes,sd.token_count,sd.sha256,sd.unique_key,sd.artifact ";
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final RowMapper<SourceData> rowMapper;

    public SourceDataRepository(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.rowMapper = (rs, n) -> new SourceData(
                rs.getLong("data_id"), rs.getLong("delivery_id"), rs.getString("original_file_name"),
                rs.getString("request_namespace"),
                JdbcJson.read(mapper, rs.getString("original_locator")), JdbcJson.read(mapper, rs.getString("output_locator")),
                rs.getString("qualification"), rs.getString("filter_rule_code"), rs.getString("filter_reason"),
                rs.getLong("affected_count"), rs.getLong("size_bytes"), rs.getLong("token_count"),
                rs.getString("sha256"), rs.getString("unique_key"), JdbcJson.read(mapper, rs.getString("artifact")));
    }

    public SourceInsert insertDiscovered(long batchDeliveryId, DiscoveredObject object) {
        // 先构建本批实读的 locator。内容命中旧 SHA 时仍由当前调用方持有该次实际读取位置。
        String originalFileName = fileName(object.objectKey());
        ObjectNode locator = mapper.createObjectNode().put("schemaVersion", 1)
                .put("sourceUri", object.sourceUri()).put("sourceVersion", object.objectVersion());
        if (object.cachePath() != null && !object.cachePath().isBlank()) locator.put("cachePath", object.cachePath());
        ObjectNode canonicalLocator = locator.deepCopy();
        canonicalLocator.putArray("responsePaths");
        ObjectNode artifact = mapper.createObjectNode();
        artifact.put("artifactSeq", 1);
        artifact.put("originalFileName", originalFileName);
        artifact.put("newFileName", originalFileName);
        artifact.put("sizeBytes", object.size());
        artifact.put("sha256", object.sha256());
        artifact.put("token", object.size());
        artifact.putObject("file_mapping");
        List<Long> inserted = jdbc.query("INSERT INTO source_data(delivery_id,original_file_name,original_locator," +
                        "size_bytes,token_count,sha256,unique_key,artifact) VALUES(?,?,?::jsonb,?,?,?,?,?::jsonb) " +
                        "ON CONFLICT(unique_key) DO NOTHING RETURNING data_id", (rs, n) -> rs.getLong(1),
                batchDeliveryId, originalFileName, canonicalLocator.toString(), object.size(), object.size(), object.sha256(),
                object.sha256(), artifact.toString());
        long dataId = !inserted.isEmpty() ? inserted.get(0)
                : jdbc.queryForObject("SELECT data_id FROM source_data WHERE unique_key=?", Long.class, object.sha256());
        return new SourceInsert(dataId, locator);
    }

    public Optional<SourceData> findById(long dataId) {
        return jdbc.query("SELECT * FROM source_data WHERE data_id=?", rowMapper, dataId).stream().findFirst();
    }

    public List<SourceData> byTaskId(long taskId) {
        return jdbc.query("SELECT " + BATCH_SOURCE_COLUMNS + "FROM delivery_task t JOIN delivery_batch b ON b.delivery_id=t.delivery_id " +
                "AND b.new_file_name=t.new_file_name JOIN source_data sd ON sd.data_id=b.data_id " +
                "WHERE t.task_id=? ORDER BY b.source_seq,b.batch_item_id", rowMapper, taskId);
    }

    public List<SourceData> byBatchPackage(long batchDeliveryId, String newFileName) {
        return jdbc.query("SELECT " + BATCH_SOURCE_COLUMNS + "FROM delivery_batch b JOIN source_data sd ON sd.data_id=b.data_id " +
                "WHERE b.batch_delivery_id=? AND b.new_file_name=? ORDER BY b.source_seq,b.batch_item_id",
                rowMapper, batchDeliveryId, newFileName);
    }

    public void markSourcesQualified(long taskId, String requestNamespace) {
        // 父批次已锁定。资格总是写本批关系，只有首次归档的批次可维护全局源的历史资格。
        jdbc.update("WITH qualified AS (UPDATE delivery_batch b SET qualified_request_namespace=? FROM delivery_task t " +
                "WHERE t.task_id=? AND b.delivery_id=t.delivery_id AND b.new_file_name=t.new_file_name " +
                "RETURNING b.data_id,b.batch_delivery_id,b.qualified_request_namespace) " +
                "UPDATE source_data sd SET qualification='QUALIFIED',request_namespace=q.qualified_request_namespace " +
                "FROM qualified q WHERE sd.data_id=q.data_id AND sd.delivery_id=q.batch_delivery_id " +
                "AND (sd.qualification<>'QUALIFIED' OR sd.request_namespace<>q.qualified_request_namespace)", requestNamespace, taskId);
    }

    private static String fileName(String key) {
        String name = java.nio.file.Path.of(key).getFileName().toString();
        if (name.contains("..") || name.isBlank()) throw new IllegalArgumentException("Unsafe source file name");
        return name;
    }

    public record SourceInsert(long dataId, ObjectNode sourceLocator) {}
}
