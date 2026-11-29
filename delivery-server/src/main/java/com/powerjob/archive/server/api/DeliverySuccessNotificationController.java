package com.powerjob.archive.server.api;

import com.powerjob.archive.server.service.notification.DeliverySuccessNotificationService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.validation.Valid;
import javax.validation.constraints.NotNull;
import java.time.LocalDate;
import java.util.List;

@RestController
@RequestMapping("/api/v1/delivery-notifications")
public class DeliverySuccessNotificationController {
    private final DeliverySuccessNotificationService notifications;

    public DeliverySuccessNotificationController(DeliverySuccessNotificationService notifications) {
        this.notifications = notifications;
    }

    @PostMapping("/success")
    public DeliverySuccessNotificationService.Result send(@Valid @RequestBody Request request) {
        return notifications.send(request.startDate(), request.endDate());
    }

    @ExceptionHandler(DeliverySuccessNotificationService.Rejected.class)
    ResponseEntity<Failure> reject(DeliverySuccessNotificationService.Rejected error) {
        // 模型可以区分门禁冲突、机器人配置和外部确认结果，响应仅提供安全的业务字段。
        HttpStatus status = switch (error.code()) {
            case INVALID_DATE_RANGE -> HttpStatus.BAD_REQUEST;
            case NO_DELIVERIES -> HttpStatus.NOT_FOUND;
            case DELIVERIES_INCOMPLETE, VERIFICATION_MISMATCH, NOTIFICATION_IN_PROGRESS -> HttpStatus.CONFLICT;
            case WECOM_NOT_CONFIGURED -> HttpStatus.SERVICE_UNAVAILABLE;
            case WECOM_NOT_ACKNOWLEDGED -> HttpStatus.BAD_GATEWAY;
        };
        return ResponseEntity.status(status).body(new Failure(error.code(), error.getMessage(), error.incompleteBatchIds()));
    }

    public record Request(@NotNull LocalDate startDate, @NotNull LocalDate endDate) {}
    public record Failure(DeliverySuccessNotificationService.Code code, String message, List<Long> incompleteBatchIds) {}
}
