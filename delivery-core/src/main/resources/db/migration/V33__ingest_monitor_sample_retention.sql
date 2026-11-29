ALTER TABLE ingest_source
    ADD COLUMN monitor_pruned_since timestamptz,
    ADD COLUMN monitor_pruned_incoming_bytes bigint NOT NULL DEFAULT 0 CHECK(monitor_pruned_incoming_bytes>=0),
    ADD COLUMN monitor_pruned_observed_at timestamptz,
    ADD COLUMN monitor_pruned_object_count bigint NOT NULL DEFAULT 0 CHECK(monitor_pruned_object_count>=0),
    ADD COLUMN monitor_pruned_size_bytes bigint NOT NULL DEFAULT 0 CHECK(monitor_pruned_size_bytes>=0),
    ADD COLUMN monitor_pruned_pending_objects bigint NOT NULL DEFAULT 0 CHECK(monitor_pruned_pending_objects>=0),
    ADD COLUMN monitor_pruned_pending_bytes bigint NOT NULL DEFAULT 0 CHECK(monitor_pruned_pending_bytes>=0);

COMMENT ON COLUMN ingest_source.monitor_pruned_since IS '已过期范围总计的最早采样时间，联合近 24 小时采样提供监控起点。';
COMMENT ON COLUMN ingest_source.monitor_pruned_incoming_bytes IS '已过期范围总计中基线之后的新增及覆盖字节，与保留采样相加得到累计进数。';
COMMENT ON COLUMN ingest_source.monitor_pruned_observed_at IS '最近一条已过期范围总计的时间，用于补齐滚动趋势起点的存量。';
COMMENT ON COLUMN ingest_source.monitor_pruned_object_count IS '最近一条已过期范围总计的对象存量。';
COMMENT ON COLUMN ingest_source.monitor_pruned_size_bytes IS '最近一条已过期范围总计的字节存量。';
COMMENT ON COLUMN ingest_source.monitor_pruned_pending_objects IS '该逻辑渠道尚未纳入进数卡片的已过期新增及覆盖对象数，卡片入队后清零。';
COMMENT ON COLUMN ingest_source.monitor_pruned_pending_bytes IS '该逻辑渠道尚未纳入进数卡片的已过期新增及覆盖字节，卡片入队后清零。';

CREATE INDEX ingest_monitor_record_retention_idx ON ingest_monitor_record(observed_at,record_id) WHERE record_type='SAMPLE';
COMMENT ON INDEX ingest_monitor_record_retention_idx IS '仅索引历史采样，支持按采样时间分批归并和清理。';
