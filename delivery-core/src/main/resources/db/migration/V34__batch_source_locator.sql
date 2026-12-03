ALTER TABLE delivery_batch
    ADD COLUMN source_locator jsonb,
    ADD COLUMN qualified_request_namespace text,
    ADD CONSTRAINT ck_delivery_batch_source_locator CHECK (source_locator IS NULL OR (
        jsonb_typeof(source_locator) = 'object'
        AND source_locator ?& ARRAY['schemaVersion','sourceUri','sourceVersion']
        AND (source_locator - ARRAY['schemaVersion','sourceUri','sourceVersion','cachePath']) = '{}'::jsonb
        AND source_locator->'schemaVersion' = '1'::jsonb
        AND jsonb_typeof(source_locator->'sourceUri') = 'string'
        AND source_locator->>'sourceUri' ~ '^oss://[^/@?#]+/[^?#]+$'
        AND jsonb_typeof(source_locator->'sourceVersion') = 'string'
        AND length(source_locator->>'sourceVersion') > 0
        AND (NOT source_locator ? 'cachePath' OR (
            jsonb_typeof(source_locator->'cachePath') = 'string' AND length(source_locator->>'cachePath') > 0
        ))
    )),
    ADD CONSTRAINT ck_delivery_batch_qualified_namespace CHECK (
        qualified_request_namespace IS NULL OR qualified_request_namespace = delivery_batch
    );

COMMENT ON COLUMN delivery_batch.source_locator IS '本批发现并核验的来源位置快照。JSONB schemaVersion=1 白名单：无签名 sourceUri、sourceVersion、可选同机 cachePath；迁移前计划为空，执行时读取原来源定位。';
COMMENT ON COLUMN delivery_batch.qualified_request_namespace IS '本批实际完成修复后的资格命名空间，等于当前业务批次；为空表示尚无本批修复资格。';
COMMENT ON CONSTRAINT ck_delivery_batch_source_locator ON delivery_batch IS '限制批次来源定位 JSONB 为版本 1 的无签名对象、对象版本和可选本地缓存路径。';
COMMENT ON CONSTRAINT ck_delivery_batch_qualified_namespace ON delivery_batch IS '执行成功的修复资格只能在当前业务批次命名空间记录。';
COMMENT ON COLUMN source_data.request_namespace IS '来源首次归档所属批次的请求命名空间；后续批次复用相同 SHA 时只记录自己的 delivery_batch 资格。';
