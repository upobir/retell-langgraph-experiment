package com.example.scratch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Component
public class RetellWebSocketHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(RetellWebSocketHandler.class);
    private static final String STATIC_RESPONSE = "I've heard your statement";

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws IOException {
        sendResponseEvent(session, 0, "", true, false);
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws IOException {
        JsonNode payload;
        try {
            payload = objectMapper.readTree(message.getPayload());
        } catch (Exception ex) {
            log.warn("Unable to parse Retell websocket payload", ex);
            session.close(CloseStatus.BAD_DATA);
            return;
        }

        String interactionType = payload.path("interaction_type").asText("");
        switch (interactionType) {
            case "response_required":
            case "reminder_required":
                if (!payload.has("response_id") || !payload.get("response_id").isNumber()) {
                    log.warn("Skipping {} event without numeric response_id", interactionType);
                    return;
                }
                sendResponseEvent(
                        session,
                        payload.get("response_id").asLong(),
                        STATIC_RESPONSE,
                        true,
                        false
                );
                break;
            case "ping_pong":
                sendPingPongEvent(session, payload.path("timestamp").asLong(Instant.now().toEpochMilli()));
                break;
            case "update_only":
            case "call_details":
                // Transcript updates / call metadata are ignored in this static scaffold.
                break;
            default:
                log.debug("Ignoring unsupported interaction_type={}", interactionType);
        }
    }

    private void sendResponseEvent(
            WebSocketSession session,
            long responseId,
            String content,
            boolean contentComplete,
            boolean endCall
    ) throws IOException {
        Map<String, Object> response = new HashMap<>();
        response.put("response_type", "response");
        response.put("response_id", responseId);
        response.put("content", content);
        response.put("content_complete", contentComplete);
        response.put("end_call", endCall);
        session.sendMessage(new TextMessage(objectMapper.writeValueAsString(response)));
    }

    private void sendPingPongEvent(WebSocketSession session, long timestamp) throws IOException {
        Map<String, Object> response = new HashMap<>();
        response.put("response_type", "ping_pong");
        response.put("timestamp", timestamp);
        session.sendMessage(new TextMessage(objectMapper.writeValueAsString(response)));
    }
}
