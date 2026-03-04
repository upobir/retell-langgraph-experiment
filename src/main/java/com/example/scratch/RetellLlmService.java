package com.example.scratch;

import java.util.List;

public interface RetellLlmService {

    String generateResponse(List<ConversationTurn> conversationHistory);
}
