package merak.adapter.agentscope;

import io.agentscope.core.model.*;
import io.agentscope.core.message.*;
import reactor.core.publisher.Flux;
import merak.*;
import merak.agent.*;
import merak.api.Values;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.*;
import merak.model.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class AgentScopeGatewayTest {
    @Test
    void cumulativeSnapshotsUseLastTextAndLastUsageWithoutDoubleCounting() throws Exception {
        var action = AgentActionCodec.toJson(new AgentAction.Finish(Values.of("answer", 42)));
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var gateway =
                    AgentScopeModelGateway.jsonActions(
                            model(
                                    () ->
                                            Flux.just(
                                                    chunk(
                                                            action.substring(0, 10),
                                                            new ChatUsage(1, 1, 0)),
                                                    chunk(action, new ChatUsage(3, 2, 0)))),
                            dispatcher,
                            new JsonActionProtocol(65536, (a, b) -> a + b),
                            AgentScopeModelGateway.TextMode.SNAPSHOTS);
            var request =
                    new ModelRequest(
                            new TaskReference("model", "1"),
                            Values.empty(),
                            "query",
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
            var response =
                    gateway.execute(request, CallOptions.within(Duration.ofSeconds(2)))
                            .completion()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertEquals(
                    42,
                    ((AgentAction.Finish) response.action())
                            .output()
                            .require("answer", Integer.class));
            assertEquals(3, response.usage().inputTokens());
            assertEquals(2, response.usage().outputTokens());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {"empty", "events", "bytes", "usage", "failure"})
    void incompleteUnboundedOrFailedStreamIsRejected(String kind) throws Exception {
        var action = AgentActionCodec.toJson(new AgentAction.Finish(Values.of("answer", 42)));
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var gateway =
                    AgentScopeModelGateway.jsonActions(
                            model(
                                    () ->
                                            switch (kind) {
                                                case "empty" -> Flux.empty();
                                                case "events" ->
                                                        Flux.range(0, 1025)
                                                                .map(i -> chunk("x", null));
                                                case "bytes" ->
                                                        Flux.just(
                                                                chunk("x".repeat(1_048_577), null));
                                                case "usage" -> Flux.just(chunk(action, null));
                                                default ->
                                                        Flux.error(
                                                                new IllegalStateException(
                                                                        "provider failure"));
                                            }),
                            dispatcher,
                            new JsonActionProtocol(65536, (a, b) -> a + b));
            var request =
                    new ModelRequest(
                            new TaskReference("model", "1"),
                            Values.empty(),
                            "query",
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
            var call = gateway.execute(request, CallOptions.within(Duration.ofSeconds(2)));
            assertThrows(
                    ExecutionException.class,
                    () -> call.completion().toCompletableFuture().get(3, TimeUnit.SECONDS));
            call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(0, dispatcher.snapshot().active());
        }
    }

    static Model model(java.util.function.Supplier<Flux<ChatResponse>> response) {
        return new Model() {
            public String getModelName() {
                return "local";
            }

            public Flux<ChatResponse> stream(
                    List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
                assertTrue(tools.isEmpty());
                assertEquals(2, messages.size());
                assertEquals(1, options.getExecutionConfig().getMaxAttempts());
                return response.get();
            }
        };
    }

    static ChatResponse chunk(String text, ChatUsage usage) {
        return ChatResponse.builder()
                .content(List.of(TextBlock.builder().text(text).build()))
                .usage(usage)
                .build();
    }

    @Test
    void deltaStreamFinalUsageAndActionRunInsideOriginalMerak() throws Exception {
        var action = AgentActionCodec.toJson(new AgentAction.Finish(Values.of("answer", 42)));
        var model =
                model(
                        () ->
                                Flux.just(
                                        chunk(action.substring(0, 10), null),
                                        chunk(action.substring(10), new ChatUsage(3, 2, 0))));
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 1);
                var engine = MerakEngine.createAndStart()) {
            var gateway =
                    AgentScopeModelGateway.jsonActions(
                            model, dispatcher, new JsonActionProtocol(65536, (a, b) -> a + b));
            var definition =
                    new AgentDefinition(
                            new TaskReference("agentscope.model", "1"),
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
                    engine.submit(AgentJobs.job("agentscope", definition, AgentInput.goal("test")))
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
    void cancelDisposesTheActualStreamAndSettlesOnlyAfterUnsubscribe() throws Exception {
        var cancelled = new AtomicBoolean();
        var subscribed = new CountDownLatch(1);
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var gateway =
                    AgentScopeModelGateway.jsonActions(
                            model(
                                    () ->
                                            Flux.<ChatResponse>never()
                                                    .doOnSubscribe(s -> subscribed.countDown())
                                                    .doOnCancel(() -> cancelled.set(true))),
                            dispatcher,
                            new JsonActionProtocol(65536, (a, b) -> 0));
            var request =
                    new ModelRequest(
                            new TaskReference("agentscope.model", "1"),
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
            var call = gateway.execute(request, CallOptions.within(Duration.ofSeconds(5)));
            assertTrue(subscribed.await(3, TimeUnit.SECONDS));
            call.cancel();
            call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertTrue(cancelled.get());
            assertEquals(0, dispatcher.snapshot().active());
        }
    }
}
