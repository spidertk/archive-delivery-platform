package com.powerjob.archive.server.service.notification;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class WeComWebhookClientTest {
    @Test void refusesNonWeComEndpointsWithoutEchoingSecret() {
        var error = assertThrows(IllegalArgumentException.class,
                () -> WeComWebhookClient.address("https://example.org/cgi-bin/webhook/send?key=test-key"));
        assertFalse(error.getMessage().contains("test-key"));
    }

    @Test void acknowledgementRequiresHttp200AndIntegerZero() throws Exception {
        // 两个通知入口共用此传输门禁，HTTP 200、布尔值或字符串 0 都不能单独确认投递。
        var http = mock(HttpClient.class);
        @SuppressWarnings("unchecked")
        HttpResponse<String> response = mock(HttpResponse.class);
        when(http.send(any(HttpRequest.class), ArgumentMatchers.<HttpResponse.BodyHandler<String>>any())).thenReturn(response);
        var client = new WeComWebhookClient(new ObjectMapper(), http);
        String address = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test-key";
        when(response.statusCode()).thenReturn(200);
        for (String body : new String[]{"{\"errcode\":93000}", "{\"errcode\":false}", "{\"errcode\":\"0\"}", "bad response"}) {
            when(response.body()).thenReturn(body);
            assertThrows(WeComWebhookClient.DeliveryFailure.class, () -> client.send(address, "{}"));
        }
        when(response.body()).thenReturn("{\"errcode\":0}");
        when(response.statusCode()).thenReturn(503);
        assertThrows(WeComWebhookClient.DeliveryFailure.class, () -> client.send(address, "{}"));
        when(response.statusCode()).thenReturn(200);
        assertDoesNotThrow(() -> client.send(address, "{}"));
    }
}
