package com.example.scratch;

import java.util.List;

public interface RetellLlmService {

    String generateResponse(List<ConversationTurn> conversationHistory);

    default String generateResponse(List<ConversationTurn> conversationHistory, String systemPromptOverride) {
        return generateResponse(conversationHistory);
    }

    <T> T getStructuredResponse(List<ConversationTurn> conversationHistory, String prompt, Class<T> clazz);
}
