package com.example.scratch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.adapter.NativeWebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Component
@Slf4j
@RequiredArgsConstructor
public class RetellWebSocketHandler extends TextWebSocketHandler {

    /** Max chars per WebSocket message to avoid "message too big" (Retell buffer limit). */
    private static final int MAX_CHUNK_SIZE = 2048;

    /** Per-session buffer size (bytes) - must match Tomcat config for large Retell transcripts. */
    private static final int MAX_TEXT_MESSAGE_BUFFER_SIZE = 65_536;

    private final ConversationOrchestrator conversationOrchestrator;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws IOException {
        if (session instanceof NativeWebSocketSession nws) {
            var nativeSession = nws.getNativeSession(jakarta.websocket.Session.class);
            if (nativeSession != null) {
                nativeSession.setMaxTextMessageBufferSize(MAX_TEXT_MESSAGE_BUFFER_SIZE);
            }
        }
        conversationOrchestrator.startSession(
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
        String raw = message.getPayload();
        int chars = raw.length();
        int bytes = raw.getBytes(StandardCharsets.UTF_8).length;

        JsonNode payload;
        try {
            payload = objectMapper.readTree(raw);
        } catch (Exception ex) {
            log.warn("Unable to parse Retell websocket payload", ex);
            session.close(CloseStatus.BAD_DATA);
            return;
        }

        String interactionType = payload.path("interaction_type").asText("");
        log.info("Retell inbound session={} interaction_type={} payload_chars={} payload_bytes={}",
                session.getId(), interactionType, chars, bytes);
        // try {
        //     log.info("Retell inbound payload:\n{}", objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload));
        // } catch (Exception e) {
        //     log.info("Retell inbound payload (raw): {}", raw);
        // }
        // logInboundRetellMessage(interactionType, payload);

        // ok(turn end), what is in your menu(turn end)
        switch (interactionType) {
            case "response_required":
            case "reminder_required":
                if (!payload.has("response_id") || !payload.get("response_id").isNumber()) {
                    log.warn("Skipping {} event without numeric response_id", interactionType);
                    return;
                }
                String latestUserInput = extractLatestUserText(payload);
                long responseId = payload.get("response_id").asLong();
                conversationOrchestrator.processHumanTurn(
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
        log.info("WebSocket closed session={} code={} reason={}", session.getId(), status.getCode(), status.getReason());
        conversationOrchestrator.endSession(session.getId());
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
        if (content == null) {
            content = "";
        }
        // Chunk large responses to avoid "message too big" WebSocket close (Retell buffer limit)
        int len = content.length();
        if (len <= MAX_CHUNK_SIZE) {
            sendOneResponseEvent(session, responseId, content, contentComplete, endCall);
            return;
        }
        int offset = 0;
        while (offset < len) {
            int end = Math.min(offset + MAX_CHUNK_SIZE, len);
            String chunk = content.substring(offset, end);
            boolean isLast = end >= len;
            sendOneResponseEvent(session, responseId, chunk, isLast && contentComplete, isLast && endCall);
            offset = end;
        }
    }

    private void sendOneResponseEvent(
            WebSocketSession session,
            long responseId,
            String content,
            boolean contentComplete,
            boolean endCall
    ) throws IOException {
        log.info("Retell outbound session={} response_id={} content_complete={} end_call={} content={}",
                session.getId(), responseId, contentComplete, endCall,
                content.length() > 200 ? content.substring(0, 200) + "..." : content);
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
