CREATE INDEX idx_batch_projection_unfinished ON delivery_batch(batch_delivery_id)
    WHERE source_seq=1 AND status<>'DELIVERED';

CREATE INDEX idx_batch_projection_attention ON delivery_batch(batch_delivery_id,status,delivery_entity_id)
    WHERE source_seq=1 AND status IN('BLOCKED','PAUSED');

COMMENT ON INDEX idx_batch_projection_unfinished IS '按包首行查是否还有未交付的完整包。';
COMMENT ON INDEX idx_batch_projection_attention IS '按父单与实体定位需要阻断该组提交的完整包。';
COMMENT ON COLUMN delivery_submit.batch_extension IS
    '批次规划或提交的非 Secret JSON 对象。规划字段包括 maxPackageBytes、sourceCount、distinctSourceCount、packageCount（已交付包数）、filteredOversizedCount、allocations。historyReconciliation=true 仅由受控历史清单准备封存写入，允许按实体隔离已封存父单的异常并按包增量投影。';
