package com.example.scratch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Component
@Slf4j
@RequiredArgsConstructor
public class RetellWebSocketHandler extends TextWebSocketHandler {

    private final ConversationOrchastrator conversationOrchastrator;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws IOException {
        conversationOrchastrator.startSession(
                session.getId(),
                content -> {
                    try {
                        sendResponseEvent(session, 0, content, true, false);
                    } catch (IOException e) {
                        log.error("Failed to send response for session={}", session.getId(), e);
                    }
                }
        );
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
        // logInboundRetellMessage(interactionType, payload);
        switch (interactionType) {
            case "response_required":
            case "reminder_required":
                if (!payload.has("response_id") || !payload.get("response_id").isNumber()) {
                    log.warn("Skipping {} event without numeric response_id", interactionType);
                    return;
                }
                String latestUserInput = extractLatestUserText(payload);
                long responseId = payload.get("response_id").asLong();
                conversationOrchastrator.processHumanTurn(
                        session.getId(),
                        latestUserInput,
                        content -> {
                            try {
                                sendResponseEvent(session, responseId, content, true, false);
                            } catch (IOException e) {
                                log.error("Failed to send response for session={}", session.getId(), e);
                            }
                        }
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

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        conversationOrchastrator.endSession(session.getId());
    }

    private void logInboundRetellMessage(String interactionType, JsonNode payload) {
        JsonNode transcript = payload.path("transcript");
        if (!transcript.isArray() || transcript.isEmpty()) {
            log.info("Retell inbound interaction_type={} payload={}", interactionType, payload.toString());
            return;
        }

        JsonNode lastUtterance = transcript.get(transcript.size() - 1);
        String role = lastUtterance.path("role").asText("unknown");
        String content = lastUtterance.path("content").asText("");
        log.info(
                "Retell inbound interaction_type={} last_role={} text={}",
                interactionType,
                role,
                content
        );
    }

    private String extractLatestUserText(JsonNode payload) {
        JsonNode transcript = payload.path("transcript");
        if (!transcript.isArray() || transcript.isEmpty()) {
            return "";
        }

        for (int i = transcript.size() - 1; i >= 0; i--) {
            JsonNode utterance = transcript.get(i);
            String role = utterance.path("role").asText("").trim();
            String content = utterance.path("content").asText("").trim();
            if ("user".equalsIgnoreCase(role) && !content.isEmpty()) {
                return content;
            }
        }
        return "";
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
