package com.example.scratch;

import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Increases Tomcat's WebSocket text message buffer size (default 8KB).
 * Needed when Retell sends large transcripts or our responses exceed the buffer.
 * Covers both incoming (client→server) and outgoing (server→client) messages.
 */
@Configuration
public class TomcatWebSocketBufferConfig {

    /** 64KB - 8x Tomcat default. Handles large Retell transcripts and responses. */
    private static final int WEBSOCKET_TEXT_BUFFER_SIZE = 65_536;

    @Bean
    public WebServerFactoryCustomizer<TomcatServletWebServerFactory> tomcatWebSocketBufferCustomizer() {
        return factory -> factory.addContextCustomizers(context ->
                context.addParameter("org.apache.tomcat.websocket.textBufferSize", String.valueOf(WEBSOCKET_TEXT_BUFFER_SIZE))
        );
    }
}
