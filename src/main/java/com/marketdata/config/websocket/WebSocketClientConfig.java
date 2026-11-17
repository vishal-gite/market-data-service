package com.marketdata.config.websocket;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.Executors;

@Configuration
public class WebSocketClientConfig {

    @Bean(name = "wsHttpClient")
    public HttpClient wsHttpClient() {
        // Dedicated HTTP/WebSocket client backed by virtual thread dispatcher
        return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }
}