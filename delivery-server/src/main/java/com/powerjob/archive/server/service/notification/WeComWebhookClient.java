package com.powerjob.archive.server.service.notification;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@Component
public class WeComWebhookClient {
    private final ObjectMapper mapper;
    private final HttpClient http;

    @Autowired
    public WeComWebhookClient(ObjectMapper mapper) {
        this(mapper, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NEVER).build());
    }

    WeComWebhookClient(ObjectMapper mapper, HttpClient http) {
        this.mapper = mapper;
        this.http = http;
    }

    public static URI address(String value) {
        // 机器人 key 只允许发往企业微信固定端点，解析错误也不能回显地址。
        try {
            URI uri = URI.create(value == null ? "" : value);
            if ("https".equals(uri.getScheme()) && "qyapi.weixin.qq.com".equals(uri.getHost())
                    && "/cgi-bin/webhook/send".equals(uri.getRawPath()) && uri.getRawUserInfo() == null
                    && uri.getPort() == -1 && uri.getRawFragment() == null && uri.getRawQuery() != null
                    && uri.getRawQuery().matches("key=[A-Za-z0-9-]+")) return uri;
        } catch (IllegalArgumentException invalid) {
            // URI 原始异常包含地址和 key，只返回固定错误信息。
        }
        throw new IllegalArgumentException("A valid controlled WeCom webhook is required");
    }

    public void send(String webhookUrl, String payload) throws InterruptedException {
        // 调用方生成受控消息。HTTP 与内容确认缺一不可，远端响应和网络异常原文均不外传。
        HttpRequest request = HttpRequest.newBuilder(address(webhookUrl)).timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofString(payload)).build();
        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException failed) {
            throw new DeliveryFailure(0, null);
        }
        if (response.statusCode() != 200) throw new DeliveryFailure(response.statusCode(), null);
        int code = businessCode(response);
        if (code != 0) throw new DeliveryFailure(response.statusCode(), code);
    }

    private int businessCode(HttpResponse<String> response) {
        // 只有 JSON 整数可作为业务回执，避免将 false、缺字段或解析失败转换成成功。
        try {
            var body = mapper.readTree(response.body());
            var code = body == null ? null : body.get("errcode");
            if (code != null && code.isIntegralNumber() && code.canConvertToInt()) return code.intValue();
        } catch (IOException invalid) {
            // 响应可能包含消息内容，不进入错误或日志。
        }
        throw new DeliveryFailure(response.statusCode(), null);
    }

    public static final class DeliveryFailure extends IllegalStateException {
        private final int httpStatus;
        private final Integer businessCode;

        DeliveryFailure(int httpStatus, Integer businessCode) {
            super("WeCom delivery was not acknowledged");
            this.httpStatus = httpStatus;
            this.businessCode = businessCode;
        }

        public int httpStatus() { return httpStatus; }
        public Integer businessCode() { return businessCode; }
    }
}
