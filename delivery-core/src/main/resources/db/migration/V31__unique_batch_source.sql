-- 同一来源内容在一个批次中只属于一个计划包；单独的业务批次仍可引用同一 source_data。
ALTER TABLE delivery_batch ADD CONSTRAINT uq_delivery_batch_source_per_plan UNIQUE(batch_delivery_id, data_id);
COMMENT ON CONSTRAINT uq_delivery_batch_source_per_plan ON delivery_batch IS '一个 BATCH_CREATE 内同一份原始包内容只可规划一次，防止跨包或跨 FTP 重复。';
