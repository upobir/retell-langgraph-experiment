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
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.StateGraph;
import org.bsc.langgraph4j.action.AsyncCommandAction;
import org.bsc.langgraph4j.action.AsyncNodeAction;
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig;
import org.bsc.langgraph4j.action.Command;
import org.bsc.langgraph4j.checkpoint.MemorySaver;
import org.bsc.langgraph4j.state.AgentState;
import org.bsc.langgraph4j.state.Channel;
import org.bsc.langgraph4j.state.Channels;
import org.springframework.stereotype.Component;

import static org.bsc.langgraph4j.StateGraph.START;

@Component
@Slf4j
public class ConversationOrchestrator {

    private static final String CHANNEL_HISTORY = "history";
    private static final String CHANNEL_LAST_LLM_MESSAGE = "lastLlmMessage";
    private static final String SYSTEM_RESERVATION_RESULT_PREFIX = "reservation_result:";

    private static final String NODE_GREET_STATIC = "greet-static";
    private static final String NODE_INTENTION_CHECK_LLM = "intention-check-llm";
    private static final String NODE_INTENTION_CHECK_HUMAN = "intention-check-human";
    private static final String NODE_BUSINESS_HOURS_LLM = "business-hours-llm";
    private static final String NODE_BUSINESS_HOURS_HUMAN = "business-hours-human";
    private static final String NODE_RESERVATION_LLM = "reservation-llm";
    private static final String NODE_RESERVATION_HUMAN = "reservation-human";
    private static final String NODE_RESERVATION_FUNCTION = "reservation-function";
    private static final String NODE_RESERVATION_SUCCESS_LLM = "reservation-success-llm";
    private static final String NODE_RESERVATION_SUCCESS_HUMAN = "reservation-success-human";
    private static final String NODE_UNKNOWN_LLM = "unknown-llm";

    private final RetellLlmService retellLlmService;
    private final CompiledGraph<ConversationState> graph;
    private final Map<String, RunnableConfig> configs = new ConcurrentHashMap<>();

    private final AsyncNodeActionWithConfig<ConversationState> greetStaticNode = AsyncNodeActionWithConfig.node_async((state, config) -> {
        List<ConversationTurn> history = state.history().orElseGet(List::of);
        RetellLlmService llmService = getLlmService(config);
        String response = normalize(llmService.generateResponse(
                history,
                flowPrompt(NODE_GREET_STATIC, "greet the user",
                        "Greet the user with a welcome message. Respond in one sentence. do not ask any question, just say hello and welcome")
        ));
        if (response.isEmpty()) {
            response = "Hello! Welcome to tasty shop.";
        }
        return Map.of(
                CHANNEL_HISTORY, List.of(new ConversationTurn("assistant", response)),
                CHANNEL_LAST_LLM_MESSAGE, NODE_GREET_STATIC + "|" + response);
    }
    );

    private final AsyncNodeActionWithConfig<ConversationState> intentionCheckLlmNode =
            AsyncNodeActionWithConfig.node_async((state, config) -> {
                List<ConversationTurn> history = state.history().orElseGet(List::of);
                RetellLlmService llmService = getLlmService(config);
                String response = normalize(llmService.generateResponse(
                        history,
                        flowPrompt(NODE_INTENTION_CHECK_LLM, "ask the user what they need help with",
                                "Ask user about what they need help with, specifically say 'what do you need help with?' or a variation perhaps to make it more natural to join with previous statement. Do not offer options based on previous questions.")
                ));
                if (response.isEmpty()) {
                    response = "Would you like business hours help or to make a reservation?";
                }
                return Map.of(
                        CHANNEL_HISTORY, List.of(new ConversationTurn("assistant", response)),
                        CHANNEL_LAST_LLM_MESSAGE, NODE_INTENTION_CHECK_LLM + "|" + response);
            });

    private final AsyncNodeAction<ConversationState> intentionCheckHumanNode = AsyncNodeAction.node_async(state -> Map.of());

    private final AsyncCommandAction<ConversationState> intentionRouter = AsyncCommandAction.command_async((state, config) -> {
        IntentRoute route = classifyIntent(state.history().orElseGet(List::of), getLlmService(config));
        return new Command(route.value);
    });

    private final AsyncNodeActionWithConfig<ConversationState> businessHoursLlmNode =
            AsyncNodeActionWithConfig.node_async((state, config) -> {
                List<ConversationTurn> history = state.history().orElseGet(List::of);
                RetellLlmService llmService = getLlmService(config);
                String response = normalize(llmService.generateResponse(
                        history,
                        flowPrompt(NODE_BUSINESS_HOURS_LLM, "answer the user's business hours question",
                                "Business hours are Mon-Sun 9:00 AM to 10:00 PM. Answer the user's hours question. Respond in 25 words or less.")
                ));
                if (response.isEmpty()) {
                    response = "We are open daily from 9 AM to 9 PM. Need anything else?";
                }
                return Map.of(
                        CHANNEL_HISTORY, List.of(new ConversationTurn("assistant", response)),
                        CHANNEL_LAST_LLM_MESSAGE, NODE_BUSINESS_HOURS_LLM + "|" + response);
            });

    private final AsyncNodeAction<ConversationState> businessHoursHumanNode = AsyncNodeAction.node_async(state -> Map.of());

    private final AsyncCommandAction<ConversationState> businessHoursRouter = AsyncCommandAction.command_async((state, config) -> {
        FollowUpRoute route = classifyBusinessHoursFollowUp(state.history().orElseGet(List::of), getLlmService(config));
        return new Command(route.value);
    });

    private final AsyncNodeActionWithConfig<ConversationState> reservationLlmNode =
            AsyncNodeActionWithConfig.node_async((state, config) -> {
                List<ConversationTurn> history = state.history().orElseGet(List::of);
                RetellLlmService llmService = getLlmService(config);
                ReservationDetails details = extractReservationDetails(history, llmService);

                String response;
                if (!details.hasTime() && !details.hasPeople()) {
                    response = "Sure, I can help book that. What time should I reserve, and for how many people?";
                } else if (!details.hasTime()) {
                    response = "Great. What time should I make the reservation?";
                } else if (!details.hasPeople()) {
                    response = "Got it for " + details.time() + ". How many people will be joining?";
                } else {
                    response = "Perfect. I have " + details.people() + " people at " + details.time()
                            + ". Say confirm to place the reservation.";
                }
                return Map.of(
                        CHANNEL_HISTORY, List.of(new ConversationTurn("assistant", response)),
                        CHANNEL_LAST_LLM_MESSAGE, NODE_RESERVATION_LLM + "|" + response);
            });

    private final AsyncNodeAction<ConversationState> reservationHumanNode = AsyncNodeAction.node_async(state -> Map.of());

    private final AsyncCommandAction<ConversationState> reservationRouter = AsyncCommandAction.command_async((state, config) -> {
        List<ConversationTurn> history = state.history().orElseGet(List::of);
        RetellLlmService llmService = getLlmService(config);
        ReservationDetails details = extractReservationDetails(history, llmService);
        return new Command(details.isComplete() ? ReservationRoute.TO_FUNCTION.value : ReservationRoute.COLLECT_MORE.value);
    });

    private final AsyncNodeActionWithConfig<ConversationState> reservationFunctionNode =
            AsyncNodeActionWithConfig.node_async((state, config) -> {
                List<ConversationTurn> history = state.history().orElseGet(List::of);
                RetellLlmService llmService = getLlmService(config);
                ReservationDetails details = extractReservationDetails(history, llmService);

                boolean success = false;
                if (details.isComplete()) {
                    success = createReservation(details.time(), details.people());
                }

                String payload = SYSTEM_RESERVATION_RESULT_PREFIX
                        + "success=" + success
                        + ";time=" + details.time()
                        + ";people=" + details.people();

                return Map.of(CHANNEL_HISTORY, List.of(new ConversationTurn("system", payload)));
            });

    private final AsyncNodeActionWithConfig<ConversationState> reservationSuccessLlmNode =
            AsyncNodeActionWithConfig.node_async((state, config) -> {
                List<ConversationTurn> history = state.history().orElseGet(List::of);
                String reservationSummary = latestReservationResult(history).orElse("success=true;time=your time;people=your party");

                String response = normalize(getLlmService(config).generateResponse(
                        history,
                        flowPrompt(NODE_RESERVATION_SUCCESS_LLM, "confirm the reservation success to the customer",
                                "Based on this internal reservation result: " + reservationSummary + ". Confirm reservation success in one short sentence and ask if anything else is needed.")
                ));
                if (response.isEmpty()) {
                    response = "Your reservation is confirmed. Is there anything else I can help with?";
                }
                return Map.of(
                        CHANNEL_HISTORY, List.of(new ConversationTurn("assistant", response)),
                        CHANNEL_LAST_LLM_MESSAGE, NODE_RESERVATION_SUCCESS_LLM + "|" + response);
            });

    private final AsyncNodeAction<ConversationState> reservationSuccessHumanNode = AsyncNodeAction.node_async(state -> Map.of());

    private final AsyncNodeActionWithConfig<ConversationState> unknownLlmNode =
            AsyncNodeActionWithConfig.node_async((state, config) -> {
                List<ConversationTurn> history = state.history().orElseGet(List::of);
                RetellLlmService llmService = getLlmService(config);
                String response = normalize(llmService.generateResponse(
                        history,
                        flowPrompt(NODE_UNKNOWN_LLM, "inform that you can't help with that now",
                                "Politely say you can't help with that now. Respond in one or two sentence, shorter is better.")
                ));
                if (response.isEmpty()) {
                    response = "I can't help with that now. Which one do you need?";
                }
                return Map.of(
                        CHANNEL_HISTORY, List.of(new ConversationTurn("assistant", response)),
                        CHANNEL_LAST_LLM_MESSAGE, NODE_UNKNOWN_LLM + "|" + response);
            });

    public ConversationOrchestrator(RetellLlmService retellLlmService) throws Exception {
        this.retellLlmService = retellLlmService;
        this.graph = buildGraph();
    }

    private CompiledGraph<ConversationState> buildGraph() throws Exception {
        StateGraph<ConversationState> builder = new StateGraph<>(ConversationState.SCHEMA, ConversationState::new)
                .addNode(NODE_GREET_STATIC, greetStaticNode)
                .addNode(NODE_INTENTION_CHECK_LLM, intentionCheckLlmNode)
                .addNode(NODE_INTENTION_CHECK_HUMAN, intentionCheckHumanNode)
                .addNode(NODE_BUSINESS_HOURS_LLM, businessHoursLlmNode)
                .addNode(NODE_BUSINESS_HOURS_HUMAN, businessHoursHumanNode)
                .addNode(NODE_RESERVATION_LLM, reservationLlmNode)
                .addNode(NODE_RESERVATION_HUMAN, reservationHumanNode)
                .addNode(NODE_RESERVATION_FUNCTION, reservationFunctionNode)
                .addNode(NODE_RESERVATION_SUCCESS_LLM, reservationSuccessLlmNode)
                .addNode(NODE_RESERVATION_SUCCESS_HUMAN, reservationSuccessHumanNode)
                .addNode(NODE_UNKNOWN_LLM, unknownLlmNode)
                .addEdge(START, NODE_GREET_STATIC)
                .addEdge(NODE_GREET_STATIC, NODE_INTENTION_CHECK_LLM)
                .addEdge(NODE_INTENTION_CHECK_LLM, NODE_INTENTION_CHECK_HUMAN)
                .addConditionalEdges(NODE_INTENTION_CHECK_HUMAN, intentionRouter, Map.of(
                        IntentRoute.BUSINESS_HOURS.value, NODE_BUSINESS_HOURS_LLM,
                        IntentRoute.RESERVATION.value, NODE_RESERVATION_LLM,
                        IntentRoute.UNKNOWN.value, NODE_UNKNOWN_LLM
                ))
                .addEdge(NODE_UNKNOWN_LLM, NODE_INTENTION_CHECK_LLM)
                .addEdge(NODE_BUSINESS_HOURS_LLM, NODE_BUSINESS_HOURS_HUMAN)
                .addConditionalEdges(NODE_BUSINESS_HOURS_HUMAN, businessHoursRouter, Map.of(
                        FollowUpRoute.QUERY_NOT_SATISFIED.value, NODE_BUSINESS_HOURS_LLM,
                        FollowUpRoute.QUERY_SATISFACTION.value, NODE_INTENTION_CHECK_LLM
                ))
                .addEdge(NODE_RESERVATION_LLM, NODE_RESERVATION_HUMAN)
                .addConditionalEdges(NODE_RESERVATION_HUMAN, reservationRouter, Map.of(
                        ReservationRoute.COLLECT_MORE.value, NODE_RESERVATION_LLM,
                        ReservationRoute.TO_FUNCTION.value, NODE_RESERVATION_FUNCTION
                ))
                .addEdge(NODE_RESERVATION_FUNCTION, NODE_RESERVATION_SUCCESS_LLM)
                .addEdge(NODE_RESERVATION_SUCCESS_LLM, NODE_RESERVATION_SUCCESS_HUMAN)
                .addEdge(NODE_RESERVATION_SUCCESS_HUMAN, NODE_INTENTION_CHECK_LLM);

        CompileConfig compileConfig = CompileConfig.builder()
                .checkpointSaver(new MemorySaver())
                .interruptBefore(
                        NODE_INTENTION_CHECK_HUMAN,
                        NODE_BUSINESS_HOURS_HUMAN,
                        NODE_RESERVATION_HUMAN,
                        NODE_RESERVATION_SUCCESS_HUMAN
                )
                .interruptBeforeEdge(true)
                .releaseThread(true)
                .build();
        return builder.compile(compileConfig);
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
            int lastTurnIndex = -1;
            List<String> bufferedResponses = new ArrayList<>();
            for (var nodeOutput : graph.stream(Map.of(), config)) {
                // log.info("node = {}", nodeOutput);
            }
            // Use final graph state as source of truth when consecutive nodes produce updates
            lastTurnIndex = consumeUpdates(lastTurnIndex, graph.getState(config).state(), bufferedResponses);
            if (respond != null && !bufferedResponses.isEmpty()) {
                respond.accept(String.join(" ", bufferedResponses));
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

        // log.info("HUMAN");

        try {
            RunnableConfig config = configs.get(sessionId);
            graph.updateState(
                    config,
                    Map.of(CHANNEL_HISTORY, List.of(new ConversationTurn("user", normalize(latestUserInput)))),
                    null
            );

            List<ConversationTurn> history = graph.getState(config).state().history().orElseGet(List::of);
            int lastTurnIndex = history.size() - 1;
            List<String> bufferedResponses = new ArrayList<>();
            for (var nodeOutput : graph.stream(GraphInput.resume(), config)) {
                // log.info("node = {}", nodeOutput);
            }
            lastTurnIndex = consumeUpdates(lastTurnIndex, graph.getState(config).state(), bufferedResponses);
            if (respond != null && !bufferedResponses.isEmpty()) {
                // log.info("==== bufferedResponses = {}", bufferedResponses);
                respond.accept(String.join(" ", bufferedResponses));
            }
        } catch (Exception ex) {
            log.error("Graph execution failed for session={}: {}", sessionId, ex.getMessage(), ex);
        }
    }

    public void endSession(String sessionId) {
        if (sessionId == null || sessionId.isBlank()) {
            return;
        }
        configs.remove(sessionId);
    }

    private int consumeUpdates(int lastTurnIndex, ConversationState state, List<String> bufferedResponses) {
        List<ConversationTurn> history = state.history().orElseGet(List::of);
        for (int index = lastTurnIndex + 1; index < history.size(); index++) {
            ConversationTurn turn = history.get(index);
            if ("assistant".equalsIgnoreCase(turn.role())) {
                String content = normalize(turn.content());
                if (!content.isEmpty()) {
                    // log.info("AI = {}", content);
                    bufferedResponses.add(content);
                }
            }
        }
        return history.size() - 1;
    }

    private RetellLlmService getLlmService(RunnableConfig config) {
        return (RetellLlmService) config.metadata("llm-service").orElseThrow();
    }

    private IntentRoute classifyIntent(List<ConversationTurn> history, RetellLlmService llmService) {
        IntentRouting structured = llmService.getStructuredResponse(
                history,
                flowPrompt(NODE_INTENTION_CHECK_HUMAN, "classify the user's intent based on their latest response",
                        "Determine if user wants to talk about business hours or reservation or something else. Return intent as BUSINESS_HOURS, RESERVATION, or UNKNOWN."),
                IntentRouting.class
        );
        return structured.intent;
    }

    private FollowUpRoute classifyBusinessHoursFollowUp(List<ConversationTurn> history, RetellLlmService llmService) {
        BusinessHoursFollowUpRouting structured = llmService.getStructuredResponse(
                history,
                flowPrompt(NODE_BUSINESS_HOURS_HUMAN, "determine if the user's query about business hours is satisfied",
                        "Based on user's latest response, determine if user still wants to talk about business hours or not. Return route as QUERY_SATISFACTION (user is done) or QUERY_NOT_SATISFIED (user has more questions)."),
                BusinessHoursFollowUpRouting.class
        );
        return structured.route;
    }

    private ReservationDetails extractReservationDetails(List<ConversationTurn> history, RetellLlmService llmService) {
        ReservationExtraction structured = llmService.getStructuredResponse(
                history,
                flowPrompt(NODE_RESERVATION_HUMAN, "extract reservation time and number of people from the conversation",
                        "Extract reservation details from the conversation. Return structured keys: time (string) and people (integer). If missing, use empty string for time and 0 for people."),
                ReservationExtraction.class
        );

        String time = normalize(structured != null ? structured.time : "");
        int people = structured != null ? Math.max(structured.people, 0) : 0;

        return new ReservationDetails(time, people);
    }

    private Optional<String> latestReservationResult(List<ConversationTurn> history) {
        for (int i = history.size() - 1; i >= 0; i--) {
            ConversationTurn turn = history.get(i);
            if ("system".equalsIgnoreCase(turn.role()) && turn.content() != null
                    && turn.content().startsWith(SYSTEM_RESERVATION_RESULT_PREFIX)) {
                return Optional.of(turn.content().substring(SYSTEM_RESERVATION_RESULT_PREFIX.length()));
            }
        }
        return Optional.empty();
    }

    private boolean createReservation(String reservationTime, int numberOfPeople) {
        log.info("Stub reservation created: time='{}', people={}", reservationTime, numberOfPeople);
        return true;
    }

    private String normalize(String text) {
        return text == null ? "" : text.trim();
    }

    private static String flowPrompt(String node, String purpose, String instruction) {
        return "You are a phone assistant for a restaurant who is following a flow chart to converse with customer. "
                + "Currently you are at " + node + " and the purpose of the node is to " + purpose + ". "
                + "Follow the below instruction to generate response/data. " + instruction;
    }

    private record ReservationDetails(String time, int people) {
        boolean hasTime() {
            return time != null && !time.isBlank();
        }

        boolean hasPeople() {
            return people > 0;
        }

        boolean isComplete() {
            return hasTime() && hasPeople();
        }
    }

    static class IntentRouting {
        public IntentRoute intent;
    }

    static class BusinessHoursFollowUpRouting {
        public FollowUpRoute route;
    }

    static class ReservationExtraction {
        public String time;
        public int people;
    }

    enum IntentRoute {
        BUSINESS_HOURS("business-hours"),
        RESERVATION("reservation"),
        UNKNOWN("unknown");

        final String value;

        IntentRoute(String value) {
            this.value = value;
        }
    }

    enum FollowUpRoute {
        QUERY_SATISFACTION("query-satisfaction"),
        QUERY_NOT_SATISFIED("query-not-satisfied");

        final String value;

        FollowUpRoute(String value) {
            this.value = value;
        }
    }

    enum ReservationRoute {
        TO_FUNCTION("to-function"),
        COLLECT_MORE("collect-more");

        final String value;

        ReservationRoute(String value) {
            this.value = value;
        }
    }


    static class ConversationState extends AgentState {
        static final Map<String, Channel<?>> SCHEMA = Map.of(
                CHANNEL_HISTORY, Channels.base((Object a, Object b) -> {
                    ArrayList<ConversationTurn> result = new ArrayList<>();
                    if (a != null) {
                        result.addAll((List<ConversationTurn>) a);
                    }
                    if (b != null) {
                        result.addAll((List<ConversationTurn>) b);
                    }
                    return result;
                }),
                CHANNEL_LAST_LLM_MESSAGE, Channels.base((Object a, Object b) -> {
                    return b;
                })
        );

        ConversationState(Map<String, Object> initData) {
            super(initData);
        }

        @SuppressWarnings("unchecked")
        Optional<List<ConversationTurn>> history() {
            return value(CHANNEL_HISTORY).map(it -> (List<ConversationTurn>) it);
        }

        Optional<String> lastLlmMessage() {
            return value(CHANNEL_LAST_LLM_MESSAGE).map(Object::toString);
        }
    }
}
