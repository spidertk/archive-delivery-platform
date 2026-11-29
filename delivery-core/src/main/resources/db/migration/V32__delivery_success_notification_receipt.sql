CREATE TABLE archive_delivery.delivery_success_notification (
    start_date date NOT NULL,
    end_date date NOT NULL CHECK(end_date >= start_date),
    report_sha256 varchar(64) NOT NULL CHECK(report_sha256 ~ '^[0-9a-f]{64}$'),
    attempt_id uuid NOT NULL,
    reserved_until timestamptz NOT NULL,
    sent_at timestamptz,
    PRIMARY KEY(start_date, end_date, report_sha256)
);

COMMENT ON TABLE archive_delivery.delivery_success_notification IS '手动发起的交付汇总通知回执及短时并发占位，每个业务日期区间和已验真任务快照唯一。';
COMMENT ON COLUMN archive_delivery.delivery_success_notification.start_date IS '汇总起始业务交付日，包含当天。';
COMMENT ON COLUMN archive_delivery.delivery_success_notification.end_date IS '汇总结束业务交付日，包含当天。';
COMMENT ON COLUMN archive_delivery.delivery_success_notification.report_sha256 IS '按 task_id 排序的成功任务 ID 列表 SHA-256，以相同覆盖范围去重。';
COMMENT ON COLUMN archive_delivery.delivery_success_notification.attempt_id IS '当前手动投递的随机令牌，限制本次请求写入回执。';
COMMENT ON COLUMN archive_delivery.delivery_success_notification.reserved_until IS '未确认投递的并发占位截止，过期后允许再次手动调用。';
COMMENT ON COLUMN archive_delivery.delivery_success_notification.sent_at IS '实际收到企业微信 HTTP 200 且整数 errcode=0 后的确认时间，未确认时为空。';
