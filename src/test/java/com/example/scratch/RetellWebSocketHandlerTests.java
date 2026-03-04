package com.example.scratch;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatcher;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

class RetellWebSocketHandlerTests {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final RetellLlmService llmService = conversationHistory -> "I've heard your statement";
    private final RetellWebSocketHandler handler = new RetellWebSocketHandler(llmService);

    @Test
    void sendsBeginMessageOnConnect() throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-connect");

        handler.afterConnectionEstablished(session);

        verify(session).sendMessage(argThat(messageMatchesJson(
                "response",
                0,
                "",
                true
        )));
    }

    @Test
    void sendsStaticResponseForResponseRequired() throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-response");
        TextMessage inbound = new TextMessage("""
                {"interaction_type":"response_required","response_id":7}
                """);

        handler.handleTextMessage(session, inbound);

        verify(session).sendMessage(argThat(messageMatchesJson(
                "response",
                7,
                "I've heard your statement",
                true
        )));
    }

    @Test
    void sendsStaticResponseForReminderRequired() throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-reminder");
        TextMessage inbound = new TextMessage("""
                {"interaction_type":"reminder_required","response_id":12}
                """);

        handler.handleTextMessage(session, inbound);

        verify(session).sendMessage(argThat(messageMatchesJson(
                "response",
                12,
                "I've heard your statement",
                true
        )));
    }

    @Test
    void echoesPingPongEvent() throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-ping");
        TextMessage inbound = new TextMessage("""
                {"interaction_type":"ping_pong","timestamp":1703302407333}
                """);

        handler.handleTextMessage(session, inbound);

        verify(session).sendMessage(argThat((TextMessage message) -> {
            try {
                JsonNode node = objectMapper.readTree(message.getPayload());
                return "ping_pong".equals(node.path("response_type").asText())
                        && node.path("timestamp").asLong() == 1703302407333L;
            } catch (Exception ex) {
                return false;
            }
        }));
    }

    @Test
    void ignoresUpdateOnlyEvent() throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-update");
        TextMessage inbound = new TextMessage("""
                {"interaction_type":"update_only"}
                """);

        handler.handleTextMessage(session, inbound);

        verify(session, never()).sendMessage(org.mockito.ArgumentMatchers.any(TextMessage.class));
    }

    @Test
    void closesSessionForInvalidJson() throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-invalid-json");
        TextMessage inbound = new TextMessage("not-json");

        handler.handleTextMessage(session, inbound);

        verify(session).close(CloseStatus.BAD_DATA);
    }

    private ArgumentMatcher<TextMessage> messageMatchesJson(
            String responseType,
            int responseId,
            String content,
            boolean contentComplete
    ) {
        return message -> {
            try {
                JsonNode node = objectMapper.readTree(message.getPayload());
                return responseType.equals(node.path("response_type").asText())
                        && node.path("response_id").asInt() == responseId
                        && content.equals(node.path("content").asText())
                        && node.path("content_complete").asBoolean() == contentComplete
                        && !node.path("end_call").asBoolean();
            } catch (Exception ex) {
                return false;
            }
        };
    }
}
