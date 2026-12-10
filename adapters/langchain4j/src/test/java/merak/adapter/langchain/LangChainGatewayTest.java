package merak.adapter.langchain;

import merak.*;
import merak.agent.*;
import merak.api.Values;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.*;
import merak.model.*;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import dev.langchain4j.data.message.AiMessage;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class LangChainGatewayTest {
    @Test
    void typedLowLevelModelRunsThroughMerakWithoutAiServicesOrExtraLoop() throws Exception {
        ChatModel model =
                new ChatModel() {
                    public ChatResponse doChat(ChatRequest request) {
                        assertTrue(
                                Thread.currentThread()
                                        .getName()
                                        .startsWith("merak-external-platform"));
                        assertEquals(2, request.messages().size());
                        return ChatResponse.builder()
                                .aiMessage(
                                        AiMessage.from(
                                                AgentActionCodec.toJson(
                                                        new AgentAction.Finish(
                                                                Values.of("answer", 42)))))
                                .tokenUsage(new TokenUsage(3, 2))
                                .build();
                    }
                };
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 1);
                var engine = MerakEngine.createAndStart()) {
            var gateway =
                    LangChainModelGateway.jsonActions(
                            model, dispatcher, new JsonActionProtocol(65536, (a, b) -> a + b));
            var definition =
                    new AgentDefinition(
                            new TaskReference("langchain.model", "1"),
                            new GatewayModelClient(
                                    gateway, CallOptions.within(Duration.ofSeconds(3))),
                            Values.empty(),
                            "rules",
                            new ToolRegistry(),
                            Set.of(),
                            Set.of(),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                            java.util.Optional.empty());
            var result =
                    engine.submit(AgentJobs.job("langchain", definition, AgentInput.goal("test")))
                            .completion()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    42,
                    AgentResult.from(result.result()).output().require("answer", Integer.class));
            assertEquals(
                    5, AgentResult.from(result.result()).usage().spentTokens().intValueExact());
        }
    }

    @Test
    void malformedActionIsRejectedWithoutImplicitRetry() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        ChatModel model =
                new ChatModel() {
                    public ChatResponse doChat(ChatRequest r) {
                        calls.incrementAndGet();
                        return ChatResponse.builder()
                                .aiMessage(AiMessage.from("invalid"))
                                .tokenUsage(new TokenUsage(1, 1))
                                .build();
                    }
                };
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var gateway =
                    LangChainModelGateway.jsonActions(
                            model, dispatcher, new JsonActionProtocol(65536, (a, b) -> 0));
            var request =
                    new ModelRequest(
                            new TaskReference("langchain.model", "1"),
                            Values.empty(),
                            "test",
                            List.of(),
                            List.of(),
                            100,
                            100,
                            merak.graph.ConfigurationSchema.anyObject(),
                            new merak.agent.AgentUsage(
                                    0,
                                    0,
                                    0,
                                    0,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    false),
                            0,
                            0,
                            merak.api.Values.empty());
            assertThrows(
                    ExecutionException.class,
                    () ->
                            gateway.execute(request, CallOptions.within(Duration.ofSeconds(2)))
                                    .completion()
                                    .toCompletableFuture()
                                    .get());
            assertEquals(1, calls.get());
        }
    }
}
