package com.powerjob.archive.server.service.notification;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class DeliverySuccessNotificationService {
    private static final Logger log = LoggerFactory.getLogger(DeliverySuccessNotificationService.class);
    private final DeliverySuccessReportRepository reports;
    private final DeliverySuccessReceiptRepository receipts;
    private final WeComWebhookClient webhook;
    private final ObjectMapper mapper;
    private final String webhookUrl;

    public DeliverySuccessNotificationService(DeliverySuccessReportRepository reports, DeliverySuccessReceiptRepository receipts,
                                              WeComWebhookClient webhook, ObjectMapper mapper,
                                              @Value("${archive.ingest-monitor.webhook-url:}") String webhookUrl) {
        // 与来源监控复用受控机器人地址，和监控是否启用无关。请求只提供业务日期。
        this.reports = reports;
        this.receipts = receipts;
        this.webhook = webhook;
        this.mapper = mapper;
        this.webhookUrl = webhookUrl;
    }

    public Result send(LocalDate startDate, LocalDate endDate) {
        // 用户请求才触发，取完只读快照后再发送。HTTP 调用期间不持交付事务或父批次锁。
        long started = System.nanoTime();
        if (!validDate(startDate) || !validDate(endDate) || startDate.isAfter(endDate)) {
            throw reject(Code.INVALID_DATE_RANGE, "起止业务日期必须为有效日期，且开始日期不能晚于结束日期");
        }
        var snapshot = reports.snapshot(startDate, endDate);
        long snapshotMs = elapsedMs(started);
        if (!snapshot.incompleteBatchIds().isEmpty()) {
            throw new Rejected(Code.DELIVERIES_INCOMPLETE, "业务日期区间内仍有未完成的交付批次", snapshot.incompleteBatchIds());
        }
        if (snapshot.counts().packages() == 0) {
            throw reject(Code.NO_DELIVERIES, "业务日期区间内没有完成的交付包");
        }
        if (!snapshot.verified()) {
            throw reject(Code.VERIFICATION_MISMATCH, "成品回读或来源血缘与任务事实无法对账");
        }
        return deliver(startDate, endDate, snapshot, started, snapshotMs);
    }

    private Result deliver(LocalDate startDate, LocalDate endDate, DeliverySuccessReportRepository.Snapshot report,
                           long started, long snapshotMs) {
        // 同一日期区间的同一任务集合只保留一份回执。先渲染并校验配置，再占用短时发送资格。
        var key = new DeliverySuccessReceiptRepository.Key(startDate, endDate, report.fingerprint());
        var counts = report.counts();
        var previous = receipts.sentAt(key);
        if (previous.isPresent()) return result(Status.ALREADY_SENT, key, counts, previous.get());
        requireWebhook();
        var body = mapper.createObjectNode().put("msgtype", "markdown");
        body.putObject("markdown").put("content", DeliverySuccessReport.markdown(startDate, endDate, report));
        UUID attempt = UUID.randomUUID();
        if (!receipts.reserve(key, attempt)) {
            return receipts.sentAt(key).map(sentAt -> result(Status.ALREADY_SENT, key, counts, sentAt))
                    .orElseThrow(() -> reject(Code.NOTIFICATION_IN_PROGRESS, "同一份交付通知已有发送请求占位"));
        }
        long webhookMs = post(key, attempt, body.toString());
        OffsetDateTime sentAt = receipts.acknowledge(key, attempt);
        log.info("Delivery summary acknowledged startDate={} endDate={} batchCount={} packageCount={} snapshotMs={} webhookMs={} totalMs={}",
                startDate, endDate, counts.batches(), counts.packages(), snapshotMs, webhookMs, elapsedMs(started));
        return result(Status.SENT, key, counts, sentAt);
    }

    private long post(DeliverySuccessReceiptRepository.Key key, UUID attempt, String payload) {
        // 业务明确拒绝可手动再次调用；回执不明时保留短时占位，避免立即重复群消息。
        long started = System.nanoTime();
        try {
            webhook.send(webhookUrl, payload);
            return elapsedMs(started);
        } catch (WeComWebhookClient.DeliveryFailure failed) {
            int httpStatus = failed.httpStatus();
            long webhookMs = elapsedMs(started);
            if (failed.businessCode() != null || httpStatus >= 400 && httpStatus < 500) receipts.release(key, attempt);
            log.warn("Delivery summary not acknowledged startDate={} endDate={} httpStatus={} businessCode={} webhookMs={}",
                    key.startDate(), key.endDate(), httpStatus, failed.businessCode(), webhookMs);
            throw reject(Code.WECOM_NOT_ACKNOWLEDGED, "企业微信未确认收到交付通知");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw reject(Code.WECOM_NOT_ACKNOWLEDGED, "企业微信未确认收到交付通知");
        }
    }

    private void requireWebhook() {
        try {
            WeComWebhookClient.address(webhookUrl);
        } catch (IllegalArgumentException invalid) {
            throw reject(Code.WECOM_NOT_CONFIGURED, "交付服务需要配置受控的企业微信机器人");
        }
    }

    private static boolean validDate(LocalDate date) { return date != null && date.getYear() >= 1 && date.getYear() <= 9999; }

    private static long elapsedMs(long start) { return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start); }

    private static Result result(Status status, DeliverySuccessReceiptRepository.Key key,
                                 DeliverySuccessReportRepository.Counts counts, OffsetDateTime sentAt) {
        return new Result(status, key.startDate(), key.endDate(), sentAt, counts.days(), counts.batches(), counts.submissions(),
                counts.packages(), counts.artifactBytes(), counts.sources(), counts.sourceBytes());
    }

    private static Rejected reject(Code code, String message) { return new Rejected(code, message, List.of()); }

    public enum Status { SENT, ALREADY_SENT }
    public enum Code {
        INVALID_DATE_RANGE, NO_DELIVERIES, DELIVERIES_INCOMPLETE, VERIFICATION_MISMATCH,
        NOTIFICATION_IN_PROGRESS, WECOM_NOT_CONFIGURED, WECOM_NOT_ACKNOWLEDGED
    }

    public static final class Rejected extends RuntimeException {
        private final Code code;
        private final List<Long> incompleteBatchIds;

        Rejected(Code code, String message, List<Long> incompleteBatchIds) {
            super(message);
            this.code = code;
            this.incompleteBatchIds = incompleteBatchIds;
        }

        public Code code() { return code; }
        public List<Long> incompleteBatchIds() { return incompleteBatchIds; }
    }

    public record Result(Status status, LocalDate startDate, LocalDate endDate, OffsetDateTime sentAt, long deliveryDayCount,
                         long batchCount, long submissionCount, long packageCount, long artifactBytes, long sourceCount, long sourceBytes) {}
}
