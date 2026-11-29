package com.powerjob.archive.server.service.notification;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DeliverySuccessReceiptRepository {
    private final JdbcTemplate jdbc;

    public DeliverySuccessReceiptRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    boolean reserve(Key key, UUID attempt) {
        // 只占位本报告，外部发送期间不持行锁；服务中断后仅后续用户调用可以重领未确认占位。
        return jdbc.update("""
                INSERT INTO delivery_success_notification(start_date,end_date,report_sha256,attempt_id,reserved_until)
                VALUES (?,?,?,?,clock_timestamp()+interval '90 seconds')
                ON CONFLICT(start_date,end_date,report_sha256) DO UPDATE
                    SET attempt_id=excluded.attempt_id, reserved_until=excluded.reserved_until
                WHERE delivery_success_notification.sent_at IS NULL
                  AND delivery_success_notification.reserved_until<=clock_timestamp()
                """, key.startDate(), key.endDate(), key.reportSha256(), attempt) == 1;
    }

    Optional<OffsetDateTime> sentAt(Key key) {
        return jdbc.query("""
                SELECT sent_at FROM delivery_success_notification WHERE start_date=? AND end_date=? AND report_sha256=?
                    AND sent_at IS NOT NULL
                """, (rs, row) -> rs.getObject(1, OffsetDateTime.class),
                key.startDate(), key.endDate(), key.reportSha256()).stream().findFirst();
    }

    void release(Key key, UUID attempt) {
        // 明确被群端拒绝后允许用户再次调用；旧请求不能释放新请求的占位。
        jdbc.update("""
                UPDATE delivery_success_notification SET reserved_until=clock_timestamp()
                WHERE start_date=? AND end_date=? AND report_sha256=? AND attempt_id=? AND sent_at IS NULL
                """, key.startDate(), key.endDate(), key.reportSha256(), attempt);
    }

    OffsetDateTime acknowledge(Key key, UUID attempt) {
        // 仅在群端已确认且令牌仍属于该请求时保存真实发送时间。
        return jdbc.queryForObject("""
                UPDATE delivery_success_notification SET sent_at=clock_timestamp()
                WHERE start_date=? AND end_date=? AND report_sha256=? AND attempt_id=? AND sent_at IS NULL RETURNING sent_at
                """, (rs, row) -> rs.getObject(1, OffsetDateTime.class),
                key.startDate(), key.endDate(), key.reportSha256(), attempt);
    }

    record Key(LocalDate startDate, LocalDate endDate, String reportSha256) {}
}
