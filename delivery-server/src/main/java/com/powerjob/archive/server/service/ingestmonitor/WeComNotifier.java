package com.powerjob.archive.server.service.ingestmonitor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.powerjob.archive.server.service.notification.WeComWebhookClient;
import org.springframework.stereotype.Component;

@Component
public class WeComNotifier {
    private final MonitorSettings settings;
    private final ObjectMapper mapper;
    private final WeComWebhookClient webhook;

    public WeComNotifier(MonitorSettings settings, ObjectMapper mapper, WeComWebhookClient webhook) {
        this.settings = settings;
        this.mapper = mapper;
        this.webhook = webhook;
    }

    public void send(String payload) throws Exception {
        // 来源监控只发送持久化的原生卡片，跳转地址必须等于配置的只读看板。
        var message=mapper.readTree(payload);
        settings.validateDashboard();
        if (!message.path("msgtype").asText().equals("template_card")
                || !message.path("template_card").path("card_action").path("url").asText().equals(settings.getDashboardUrl())) {
            throw new IllegalArgumentException("Only controlled monitor cards can be delivered");
        }
        webhook.send(settings.getWebhookUrl(), payload);
    }
}
