package com.example.scratch;

import com.openai.client.OpenAIClient;
import com.openai.client.okhttp.OpenAIOkHttpClient;
import com.openai.models.ChatModel;
import com.openai.models.chat.completions.ChatCompletionAssistantMessageParam;
import com.openai.models.chat.completions.ChatCompletion;
import com.openai.models.chat.completions.ChatCompletionCreateParams;
import com.openai.models.chat.completions.StructuredChatCompletion;
import com.openai.models.chat.completions.StructuredChatCompletionCreateParams;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class OpenAiRetellLlmService implements RetellLlmService {

    private static final String FALLBACK_RESPONSE = "I've heard your statement";

    @Value("${retell.llm.system-prompt:try to answer user within 20 words}")
    private String systemPrompt;

    private volatile OpenAIClient openAIClient;

    @Override
    public String generateResponse(List<ConversationTurn> conversationHistory) {
        return generateResponse(conversationHistory, systemPrompt);
    }

    @Override
    public String generateResponse(List<ConversationTurn> conversationHistory, String systemPromptOverride) {
        try {
            ChatCompletionCreateParams.Builder params = ChatCompletionCreateParams.builder()
                    .model(ChatModel.GPT_4O_MINI)
                    .addSystemMessage(systemPromptOverride != null ? systemPromptOverride : systemPrompt);

            for (ConversationTurn turn : conversationHistory) {
                String content = turn.content() == null ? "" : turn.content().trim();
                if (content.isEmpty()) {
                    continue;
                }
                if ("user".equalsIgnoreCase(turn.role())) {
                    params.addUserMessage(content);
                } else {
                    params.addMessage(ChatCompletionAssistantMessageParam.builder()
                            .content(content)
                            .build());
                }
            }

            ChatCompletion completion = client().chat().completions().create(params.build());
            return completion.choices().stream()
                    .map(ChatCompletion.Choice::message)
                    .flatMap(message -> message.content().stream())
                    .map(String::trim)
                    .filter(text -> !text.isEmpty())
                    .findFirst()
                    .orElse(FALLBACK_RESPONSE);
        } catch (Exception ex) {
            log.error("OpenAI generation failed (historySize={}): {} - using fallback",
                    conversationHistory != null ? conversationHistory.size() : 0, ex.getMessage(), ex);
            return FALLBACK_RESPONSE;
        }
    }

    @Override
    public <T> T getStructuredResponse(List<ConversationTurn> conversationHistory, String prompt, Class<T> clazz) {
        try {
            ChatCompletionCreateParams.Builder paramsBuilder = ChatCompletionCreateParams.builder()
                    .model(ChatModel.GPT_4O_MINI)
                    .addSystemMessage(prompt != null ? prompt : systemPrompt);

            for (ConversationTurn turn : conversationHistory) {
                String content = turn.content() == null ? "" : turn.content().trim();
                if (content.isEmpty()) {
                    continue;
                }
                if ("user".equalsIgnoreCase(turn.role())) {
                    paramsBuilder.addUserMessage(content);
                } else {
                    paramsBuilder.addMessage(ChatCompletionAssistantMessageParam.builder()
                            .content(content)
                            .build());
                }
            }

            StructuredChatCompletionCreateParams<T> params = paramsBuilder.responseFormat(clazz).build();

            StructuredChatCompletion<T> completion = client().chat().completions().create(params);
            return completion.choices().stream()
                    .flatMap(choice -> choice.message().content().stream())
                    .filter(clazz::isInstance)
                    .map(clazz::cast)
                    .findFirst()
                    .orElse(null);
        } catch (Exception ex) {
            log.error("OpenAI structured generation failed (type={}): {}", clazz.getSimpleName(), ex.getMessage(), ex);
            return null;
        }
    }

    private OpenAIClient client() {
        OpenAIClient cached = openAIClient;
        if (cached != null) {
            return cached;
        }
        synchronized (this) {
            if (openAIClient == null) {
                openAIClient = OpenAIOkHttpClient.fromEnv();
            }
            return openAIClient;
        }
    }
}
