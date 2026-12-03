package com.powerjob.archive.core.repository;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.powerjob.archive.core.domain.BatchPackage;
import com.powerjob.archive.core.domain.DeliveryBatchItem;
import com.powerjob.archive.core.domain.SourceData;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.List;

@Repository
public class DeliveryBatchRepository {
    private final JdbcTemplate jdbc;
    private final RowMapper<DeliveryBatchItem> itemMapper;

    public DeliveryBatchRepository(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        // 迁移前的关系定位为空，读取时保留区别以便区分已冻结位置和旧 locator 回退。
        this.itemMapper = (rs, n) -> new DeliveryBatchItem(
                rs.getLong("batch_item_id"), rs.getLong("batch_delivery_id"), rs.getLong("data_id"),
                rs.getString("delivery_batch"), rs.getString("original_file_name"), rs.getString("new_file_name"),
                rs.getInt("source_seq"), rs.getString("status"), rs.getLong("delivery_entity_id"),
                rs.getString("entity_code"), rs.getString("worker_group"), (Long) rs.getObject("delivery_id"),
                rs.getObject("created_at", java.time.OffsetDateTime.class),
                rs.getObject("started_at", java.time.OffsetDateTime.class),
                rs.getObject("completed_at", java.time.OffsetDateTime.class),
                JdbcJson.read(mapper, rs.getString("source_locator")), rs.getString("qualified_request_namespace"));
    }

    public void insertPlanned(long batchDeliveryId, SourceData source, String deliveryBatch, String originalFileName,
                              String newFileName, int sourceSeq, long entityId, String entityCode, String workerGroup,
                              JsonNode sourceLocator) {
        jdbc.update("INSERT INTO delivery_batch(batch_delivery_id,data_id,delivery_batch,original_file_name,new_file_name," +
                        "source_seq,delivery_entity_id,entity_code,worker_group,source_locator) VALUES(?,?,?,?,?,?,?,?,?,?::jsonb)",
                batchDeliveryId, source.dataId(), deliveryBatch, originalFileName, newFileName, sourceSeq,
                entityId, entityCode, workerGroup, sourceLocator == null ? null : sourceLocator.toString());
    }

    public void insertReconciledPart(long parentId, String batchName, JsonNode rows, OffsetDateTime submittedSince) {
        // 复用经过归档的 SHA 与字节数，重新绑定镜像定位。现网已受理和旧补传已规划的来源不能进入新父单。
        int inserted = jdbc.update("""
                INSERT INTO delivery_batch(batch_delivery_id,data_id,delivery_batch,original_file_name,new_file_name,
                    source_seq,delivery_entity_id,entity_code,worker_group,source_locator)
                SELECT ?,sd.data_id,?,r.file_name,r.pack_name,r.seq,r.entity_id,r.entity_code,r.worker_group,r.locator
                FROM jsonb_to_recordset(?::jsonb) r(sha text,size_bytes bigint,file_name text,pack_name text,
                    seq integer,entity_id bigint,entity_code text,worker_group text,locator jsonb)
                JOIN source_data sd ON sd.unique_key=r.sha AND sd.size_bytes=r.size_bytes
                WHERE NOT EXISTS (
                  SELECT 1 FROM delivery_batch old
                  JOIN delivery_submit parent ON parent.delivery_id=old.batch_delivery_id
                  LEFT JOIN delivery_submit child ON child.delivery_id=old.delivery_id
                  WHERE old.data_id=sd.data_id AND parent.delivery_id<>? AND (
                    (child.submission_type='BATCH_SUBMIT' AND child.submitted_at>=?)
                    OR (parent.delivery_batch LIKE 'history-recovery-%' AND parent.created_at>=?)
                    OR (old.delivery_id IS NULL AND EXISTS (
                      SELECT 1 FROM delivery_submit c WHERE c.batch_delivery_id=parent.delivery_id
                      AND c.submission_type='BATCH_SUBMIT' AND c.submitted_at>=?))
                  )
                )
                """, parentId, batchName, rows.toString(), parentId, submittedSince, submittedSince, submittedSince);
        if (inserted != rows.size()) {
            throw new IllegalArgumentException("History source archive identity or post-cutoff reservation changed");
        }
    }

    public List<BatchPackage> availablePackages(long batchDeliveryId, long entityId, int limit) {
        return jdbc.query("SELECT new_file_name,worker_group,count(*) AS source_count,sum(sd.size_bytes) AS source_bytes " +
                        "FROM delivery_batch b JOIN source_data sd ON sd.data_id=b.data_id " +
                        "WHERE b.batch_delivery_id=? AND b.delivery_entity_id=? AND b.delivery_id IS NULL AND b.status='PLANNED' " +
                        "GROUP BY b.new_file_name,b.worker_group ORDER BY b.new_file_name LIMIT ?",
                (rs, n) -> new BatchPackage(rs.getString("new_file_name"), rs.getString("worker_group"),
                        rs.getInt("source_count"), rs.getLong("source_bytes")), batchDeliveryId, entityId, limit);
    }

    /** 只领取与规划归属一致的行，调用方在父批次锁内验证整包行数并回滚不完整领取。 */
    public int assign(long batchDeliveryId, String newFileName, long deliveryId, long entityId, String workerGroup) {
        return jdbc.update("UPDATE delivery_batch SET delivery_id=?,status='PROCESSING',started_at=COALESCE(started_at,now()) " +
                "WHERE batch_delivery_id=? AND new_file_name=? AND delivery_entity_id=? AND worker_group=? " +
                "AND delivery_id IS NULL AND status='PLANNED'",
                deliveryId, batchDeliveryId, newFileName, entityId, workerGroup);
    }

    public List<DeliveryBatchItem> byBatch(long batchDeliveryId) {
        return jdbc.query("SELECT * FROM delivery_batch WHERE batch_delivery_id=? ORDER BY new_file_name,source_seq,batch_item_id",
                itemMapper, batchDeliveryId);
    }

    public List<DeliveryBatchItem> byTask(long deliveryId, String newFileName) {
        return jdbc.query("SELECT * FROM delivery_batch WHERE delivery_id=? AND new_file_name=? ORDER BY source_seq,batch_item_id",
                itemMapper, deliveryId, newFileName);
    }
}
