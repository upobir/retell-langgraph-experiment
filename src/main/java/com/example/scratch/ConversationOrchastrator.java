package com.example.scratch;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import lombok.extern.slf4j.Slf4j;
import org.bsc.langgraph4j.CompileConfig;
import org.bsc.langgraph4j.CompiledGraph;
import org.bsc.langgraph4j.GraphInput;
import org.bsc.langgraph4j.GraphStateException;
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.StateGraph;
import org.bsc.langgraph4j.CompiledGraph.StreamMode;
import org.bsc.langgraph4j.action.AsyncCommandAction;
import org.bsc.langgraph4j.action.AsyncNodeAction;
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig;
import org.bsc.langgraph4j.action.Command;
import org.bsc.langgraph4j.checkpoint.MemorySaver;
import org.bsc.langgraph4j.state.AgentState;
import org.bsc.langgraph4j.state.Channel;
import org.bsc.langgraph4j.state.Channels;
import org.bsc.langgraph4j.state.StateSnapshot;
import org.springframework.stereotype.Component;

import static org.bsc.langgraph4j.StateGraph.START;

@Component
@Slf4j
public class ConversationOrchastrator {

    private static final String NODE_GREET = "greet";
    private static final String NODE_HUMAN_GREET = "human-greet";
    private static final String NODE_HUMAN_ADMIN = "human";
    private static final String NODE_HUMAN_NON_ADMIN = "human-non-admin";
    private static final String NODE_LLM_ADMIN = "llm-admin";
    private static final String NODE_LLM_NON_ADMIN = "llm-non-admin";
    private static final String CHANNEL_HISTORY = "history";
    private static final String FALLBACK_RESPONSE = "I've heard your statement";

    private final RetellLlmService retellLlmService;
    private final CompiledGraph<ConversationState> graph;
    private final Map<String, RunnableConfig> configs = new ConcurrentHashMap<>();


    private final AsyncNodeAction<ConversationState> greetNode = AsyncNodeAction.node_async(state -> {
        return Map.of(CHANNEL_HISTORY, new ConversationTurn("assistant", "Hello! What is your name?"));
    });

    private final AsyncCommandAction<ConversationState> checkNameRouter = AsyncCommandAction.command_async((state, config) -> {
        var history = state.history().orElseGet(List::of);
        log.info("Checking name router history={}", history);
        if(history.get(history.size() - 1).content().contains("admin")) {
            return new Command("admin");
        } else {
            return new Command("non-admin");
        }
    });

    private final AsyncNodeAction<ConversationState> humanNode = AsyncNodeAction.node_async(state -> {
        return Map.of();
    });

    private final AsyncNodeActionWithConfig<ConversationState> llmAdminNode = AsyncNodeActionWithConfig.node_async((state, config) -> {
        List<ConversationTurn> history = state.history().orElseGet(List::of);
        RetellLlmService llmService = (RetellLlmService) config.metadata("llm-service").orElseThrow();
        String response = normalize(llmService.generateResponse(history, "Answer what ever user wants to know, respond in 20 words or less"));
        if (response.isEmpty()) {
            response = FALLBACK_RESPONSE;
        }
        return Map.of(CHANNEL_HISTORY, new ConversationTurn("assistant", response));
    });

    private final AsyncNodeActionWithConfig<ConversationState> llmNonAdminNode = AsyncNodeActionWithConfig.node_async((state, config) -> {
        List<ConversationTurn> history = state.history().orElseGet(List::of);
        RetellLlmService llmService = (RetellLlmService) config.metadata("llm-service").orElseThrow();
        String response = normalize(llmService.generateResponse(history, "Answer only about geograph e.g. countries, their citis, location etc, respond in 20 words or less"));
        if (response.isEmpty()) {
            response = FALLBACK_RESPONSE;
        }
        return Map.of(CHANNEL_HISTORY, new ConversationTurn("assistant", response));
    });


    public ConversationOrchastrator(RetellLlmService retellLlmService) throws Exception {
        this.retellLlmService = retellLlmService;
        this.graph = buildGraph();
    }

    private CompiledGraph<ConversationState> buildGraph() throws Exception {
        StateGraph<ConversationState> builder = new StateGraph<>(ConversationState.SCHEMA, ConversationState::new)
                .addNode(NODE_GREET, greetNode)
                .addNode(NODE_HUMAN_GREET, humanNode)
                .addNode(NODE_HUMAN_ADMIN, humanNode)
                .addNode(NODE_HUMAN_NON_ADMIN, humanNode)
                .addNode(NODE_LLM_ADMIN, llmAdminNode)
                .addNode(NODE_LLM_NON_ADMIN, llmNonAdminNode)
                .addEdge(START, NODE_GREET)
                .addEdge(NODE_GREET, NODE_HUMAN_GREET)
                .addConditionalEdges(NODE_HUMAN_GREET, checkNameRouter, Map.of(
                    "admin", NODE_LLM_ADMIN,
                    "non-admin", NODE_LLM_NON_ADMIN
                ))
                .addEdge(NODE_LLM_ADMIN, NODE_HUMAN_ADMIN)
                .addEdge(NODE_LLM_NON_ADMIN, NODE_HUMAN_NON_ADMIN)
                .addEdge(NODE_HUMAN_ADMIN, NODE_LLM_ADMIN)
                .addEdge(NODE_HUMAN_NON_ADMIN, NODE_LLM_NON_ADMIN);

        CompileConfig compileConfig = CompileConfig.builder()
                .checkpointSaver(new MemorySaver())
                .interruptBefore(NODE_HUMAN_ADMIN, NODE_HUMAN_NON_ADMIN, NODE_HUMAN_GREET)
                .interruptBeforeEdge(true)
                .releaseThread(true)
                .build();
        return builder.compile(compileConfig);
    }


    private int consumeUpdates(int lastTurnIndex, ConversationState state, Consumer<String> respond) {
        List<ConversationTurn> history = state.history().orElseGet(List::of);
        for (int index = lastTurnIndex + 1; index < history.size(); index++) {
            var turn = history.get(index);
            if ("assistant".equalsIgnoreCase(turn.role()) && respond != null) {
                respond.accept(turn.content());
            }
        }
        return history.size() - 1;
    }

    public void startSession(String sessionId, Consumer<String> respond) {
        if (sessionId == null || sessionId.isBlank()) {
            return;
        }

        RunnableConfig config = RunnableConfig.builder()
            .threadId(sessionId)
            .putMetadata("llm-service", retellLlmService)
            .build();
        configs.put(sessionId, config);
        try {
            var lastTurnIndex = -1;
            for (var nodeOutput : graph.stream(Map.of(), config)) {
                log.info("node = {}", nodeOutput.node());
                lastTurnIndex = consumeUpdates(lastTurnIndex, nodeOutput.state(), respond);
            }
        } catch (Exception ex) {
            log.error("Unable to prime graph session={}: {}", sessionId, ex.getMessage(), ex);
        }
    }

    public void processHumanTurn(String sessionId, String latestUserInput, Consumer<String> respond) {
        if (sessionId == null || sessionId.isBlank()) {
            return;
        }
        if (!configs.containsKey(sessionId)) {
            return;
        }

        try {
            RunnableConfig config = configs.get(sessionId);
            graph.updateState(
                    config,
                    Map.of(CHANNEL_HISTORY, new ConversationTurn("user", normalize(latestUserInput))),
                    null
            );

            var state = graph.getState(config).state();
            var history = state.history().orElseGet(List::of);
            var lastTurnIndex = history.size() - 1;
            for (var nodeOutput : graph.stream(GraphInput.resume(), config)) {
                log.info("node = {}", nodeOutput.node());
                lastTurnIndex = consumeUpdates(lastTurnIndex, nodeOutput.state(), respond);
            }
            return;
        } catch (Exception ex) {
            log.error("Graph execution failed for session={}: {}", sessionId, ex.getMessage(), ex);
            return;
        }
    }

    public void endSession(String sessionId) {
        if (sessionId == null || sessionId.isBlank()) {
            return;
        }
        configs.remove(sessionId);
    }

    private String normalize(String text) {
        return text == null ? "" : text.trim();
    }

    static class ConversationState extends AgentState {
        static Map<String, Channel<?>> SCHEMA = Map.of(
                CHANNEL_HISTORY, Channels.appender(ArrayList::new)
        );

        public ConversationState(Map<String, Object> initData) {
            super(initData);
        }

        @SuppressWarnings("unchecked")
        Optional<List<ConversationTurn>> history() {
            return value(CHANNEL_HISTORY).map(it -> (List<ConversationTurn>) it);
        }
    }
}
