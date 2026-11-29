-- 一个只读快照完成准入、逐包核对与业务汇总，只返回接口总量、日期和实体汇总及发送去重摘要。
WITH scoped_submissions AS MATERIALIZED (
    SELECT s.delivery_id, s.batch_delivery_id, s.status
    FROM delivery_submit s
    WHERE s.submission_type='BATCH_SUBMIT' AND (
        s.delivery_date BETWEEN :startDate AND :endDate OR EXISTS (
            SELECT 1 FROM delivery_task t WHERE t.delivery_id=s.delivery_id
              AND t.delivery_date BETWEEN :startDate AND :endDate
              AND t.execution_status NOT IN ('EXPIRED','CANCELLED')))
), batches AS MATERIALIZED (
    SELECT b.delivery_id AS batch_id, src.oss_uri AS source_uri,
           b.status='DELIVERED' AND b.completed_at IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM scoped_submissions s WHERE s.batch_delivery_id=b.delivery_id
                                  AND s.status<>'DELIVERED') AS complete
    FROM delivery_submit b JOIN ingest_source src ON src.source_id=b.source_id
    WHERE b.submission_type='BATCH_CREATE' AND (b.delivery_date BETWEEN :startDate AND :endDate
        OR EXISTS (SELECT 1 FROM scoped_submissions s WHERE s.batch_delivery_id=b.delivery_id))
), blocked AS (
    SELECT batch_id FROM batches WHERE NOT complete
), packages AS MATERIALIZED (
    -- 同一任务仅采用两端最新成功记录，跨日按当前有效 task.delivery_date 归属。
    SELECT t.task_id, t.delivery_id, b.batch_id, t.delivery_date, t.new_file_name, t.size_bytes, t.completed_at,
           t.delivery_entity_id, t.worker_group, e.vendor_code, t.entity_code,
           oss.output_locator->>'uri' AS oss_uri, b.source_uri,
           t.execution_status='SUCCEEDED' AND t.completed_at IS NOT NULL AND t.size_bytes>0
               AND oss.finished_at IS NOT NULL AND ftp.finished_at IS NOT NULL
               AND oss.output_locator->>'sizeBytes'=t.size_bytes::text
               AND ftp.output_locator->>'sizeBytes'=t.size_bytes::text
               AND oss.output_locator->>'sha256' ~ '^[0-9a-f]{64}$'
               AND ftp.output_locator->>'sha256'=oss.output_locator->>'sha256'
               AND ftp.output_locator->>'uri' LIKE 'ftp://%' AS verified
    FROM scoped_submissions s JOIN batches b ON b.batch_id=s.batch_delivery_id
    JOIN delivery_task t ON t.delivery_id=s.delivery_id
    JOIN delivery_entity e ON e.delivery_entity_id=t.delivery_entity_id
    LEFT JOIN LATERAL (
        SELECT n.output_locator, n.finished_at FROM delivery_node n
        WHERE n.delivery_id=t.delivery_id AND n.task_id=t.task_id
          AND n.node_type='oss.upload' AND n.status='SUCCEEDED'
        ORDER BY n.attempt DESC, n.process_id DESC LIMIT 1
    ) oss ON true
    LEFT JOIN LATERAL (
        SELECT n.output_locator, n.finished_at FROM delivery_node n
        WHERE n.delivery_id=t.delivery_id AND n.task_id=t.task_id
          AND n.node_type='ftp.download-verify' AND n.status='SUCCEEDED'
        ORDER BY n.attempt DESC, n.process_id DESC LIMIT 1
    ) ftp ON true
    WHERE t.delivery_date BETWEEN :startDate AND :endDate AND t.execution_status NOT IN ('EXPIRED','CANCELLED')
      AND NOT EXISTS (SELECT 1 FROM blocked)
), source_links AS MATERIALIZED (
    -- 保留缺失血缘以触发失败，不能因内连接漏掉异常包而继续发送。
    SELECT d.data_id, d.size_bytes,
           i.status='DELIVERED' AND i.delivery_entity_id=p.delivery_entity_id AND i.worker_group=p.worker_group
               AND d.data_id IS NOT NULL AS verified
    FROM packages p LEFT JOIN delivery_batch i ON i.batch_delivery_id=p.batch_id AND i.delivery_id=p.delivery_id
        AND i.new_file_name=p.new_file_name
    LEFT JOIN source_data d ON d.data_id=i.data_id
), source_totals AS (
    -- 来源复用时按 data_id 取一次，保持接口全区间的来源数量和容量口径。
    SELECT count(*) AS files, coalesce(sum(size_bytes),0) AS bytes
    FROM (
        SELECT DISTINCT data_id,size_bytes FROM source_links WHERE data_id IS NOT NULL
    ) unique_sources
), totals AS (
    SELECT count(DISTINCT batch_id) AS batches, count(DISTINCT delivery_id) AS submissions,
           count(DISTINCT delivery_date) AS days, count(*) AS packages, COALESCE(sum(size_bytes),0) AS bytes,
           max(completed_at) AS completed_at,
           encode(sha256(convert_to(string_agg(task_id::text, ',' ORDER BY task_id) || ',', 'UTF8')), 'hex') AS fingerprint,
           count(*)=count(DISTINCT oss_uri) AND COALESCE(bool_and((
               verified AND oss_uri ~ '^oss://[a-z0-9][a-z0-9-]*/[^?#[:cntrl:]]+$'
               AND strpos(oss_uri,chr(92))=0 AND right(oss_uri,1)<>'/'
               AND source_uri ~ '^oss://[a-z0-9][a-z0-9-]*(/[^?#[:cntrl:]]*)?$'
               AND strpos(source_uri,chr(92))=0
           ) IS TRUE), true) AS verified
    FROM packages
), daily_totals AS (
    SELECT delivery_date AS date, count(*) AS packages, sum(size_bytes) AS bytes
    FROM packages GROUP BY delivery_date
), ftp_totals AS (
    SELECT delivery_date AS date, vendor_code AS "vendorCode", entity_code AS "entityCode",
           count(*) AS packages, sum(size_bytes) AS bytes
    FROM packages GROUP BY delivery_date,vendor_code,entity_code
)
SELECT json_build_object(
    'incompleteBatchIds', COALESCE((SELECT json_agg(batch_id ORDER BY batch_id) FROM blocked),'[]'),
    'verified', t.verified AND NOT EXISTS (SELECT 1 FROM source_links WHERE verified IS NOT TRUE),
    'fingerprint', t.fingerprint,
    'completedAt', t.completed_at,
    'counts', json_build_object('batches',t.batches,'submissions',t.submissions,'days',t.days,'packages',t.packages,
        'artifactBytes',t.bytes,'sources',s.files,'sourceBytes',s.bytes),
    'days', COALESCE((SELECT json_agg(d ORDER BY date) FROM daily_totals d),'[]'),
    'ftp', COALESCE((SELECT json_agg(f ORDER BY date,"vendorCode","entityCode") FROM ftp_totals f),'[]')
)
FROM totals t CROSS JOIN source_totals s;
