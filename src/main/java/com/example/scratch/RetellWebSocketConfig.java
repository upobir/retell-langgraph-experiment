package com.example.scratch;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

@Configuration
@EnableWebSocket
@RequiredArgsConstructor
public class RetellWebSocketConfig implements WebSocketConfigurer {

    private final RetellWebSocketHandler retellWebSocketHandler;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(retellWebSocketHandler, "/retell/custom-llm/{callId}")
                .setAllowedOrigins("*");
    }
}
