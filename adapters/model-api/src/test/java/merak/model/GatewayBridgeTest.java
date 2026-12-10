package merak.model;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class GatewayBridgeTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void ordinaryTaskSupportsNativeAsyncOrBoundedSyncWithoutBlockingBusinessWorker(
            boolean nativeAsync) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var actual = new CompletableFuture<Integer>();
        var stopped = new java.util.concurrent.atomic.AtomicBoolean();
        var early = new CompletableFuture<Integer>();
        var settled = new CompletableFuture<Void>();
        actual.whenComplete(
                (value, error) -> {
                    if (error == null) early.complete(value);
                    else early.completeExceptionally(error);
                    settled.complete(null);
                });
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder().workerThreads(1).build())) {
            ExternalClient<Integer, Integer> client =
                    nativeAsync
                            ? (input, options) -> {
                                entered.countDown();
                                return new ExternalCall<>() {
                                    public CompletionStage<Integer> result() {
                                        return early.minimalCompletionStage();
                                    }

                                    public CompletionStage<Integer> completion() {
                                        return actual.minimalCompletionStage();
                                    }

                                    public CompletionStage<Void> settled() {
                                        return settled.minimalCompletionStage();
                                    }

                                    public boolean cancel() {
                                        stopped.set(true);
                                        early.completeExceptionally(new CancellationException());
                                        return true;
                                    }
                                };
                            }
                            : new merak.external.executor.BlockingClient<>(
                                    dispatcher,
                                    input -> {
                                        entered.countDown();
                                        while (release.getCount() != 0)
                                            try {
                                                release.await();
                                            } catch (InterruptedException ignored) {
                                            }
                                        return input;
                                    });
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "external",
                                    List.of(),
                                    () ->
                                            new ExternalTask<>(
                                                    client,
                                                    CallOptions.within(Duration.ofSeconds(5)),
                                                    "lookup",
                                                    context -> 42,
                                                    value ->
                                                            TaskOutcome.result(
                                                                    Values.of("answer", value))))
                            .build();
            var light =
                    ActorAgentGraph.builder()
                            .node(
                                    "light",
                                    List.of(),
                                    () -> context -> context.setResult("answer", 1))
                            .build();
            var handle = engine.submit(MerakJob.of("external", graph));
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertTrue(
                        engine.submit(MerakJob.of("light", light))
                                .completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .isSucceed());
                assertTrue(handle.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                if (nativeAsync) assertTrue(stopped.get());
                else assertEquals(1, dispatcher.snapshot().active());
                assertFalse(settled.isDone());
            } finally {
                release.countDown();
                actual.complete(42);
            }
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (engine.resourceStatistics().admittedNodes() != 0) {
                if (System.nanoTime() > until) fail("Task bridge did not release resources");
                Thread.sleep(2);
            }
        }
    }

    @Test
    void cancellationKeepsCapacityAndLateActualUsageReachesOriginalLedger() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var operationKey = new AtomicReference<String>();
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder().workerThreads(1).build())) {
            ModelGateway gateway =
                    (request, options) -> {
                        operationKey.set(options.operationKey());
                        return dispatcher.submit(
                                () -> {
                                    entered.countDown();
                                    while (release.getCount() != 0)
                                        try {
                                            release.await();
                                        } catch (InterruptedException ignored) {
                                        }
                                    return new ModelResponse(
                                            new AgentAction.Finish(Values.of("answer", 42)),
                                            new ModelResponse.Usage(7, 4, 3));
                                },
                                options);
                    };
            var definition =
                    new AgentDefinition(
                            new TaskReference("model", "1"),
                            new GatewayModelClient(
                                    gateway, CallOptions.within(Duration.ofMillis(200))),
                            Values.empty(),
                            "rules",
                            new ToolRegistry(),
                            Set.of(),
                            Set.of(),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                            java.util.Optional.empty());
            var handle = engine.submit(AgentJobs.job("late", definition, AgentInput.goal("query")));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(operationKey.get().startsWith("merak.operation."));
                assertTrue(handle.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertEquals(1, dispatcher.snapshot().active());
            } finally {
                release.countDown();
            }
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (AgentEvent.latestUsage(handle).orElseThrow().spentTokens().intValueExact()
                    != 11) {
                if (System.nanoTime() > until) fail("Late usage did not settle");
                Thread.sleep(2);
            }
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(AgentEvent.latestUsage(handle).orElseThrow().sealed());
        }
    }

    @Test
    void customMappingReceivesTransportOperationIdentityOffWorker() throws Exception {
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var mapping =
                    new ModelMapping<String, String>() {
                        public String encode(ModelRequest r) {
                            throw new AssertionError("Transport-aware encode required");
                        }

                        public String encode(ModelRequest r, CallOptions options) {
                            assertTrue(
                                    Thread.currentThread().getName().startsWith("merak-external"));
                            return options.operationKey();
                        }

                        public ModelResponse decode(ModelRequest r, String result) {
                            return new ModelResponse(
                                    new AgentAction.Finish(Values.of("key", result)),
                                    new ModelResponse.Usage(1, 1, 1));
                        }
                    };
            var gateway = new BlockingModelGateway<>(dispatcher, mapping, value -> value);
            var request =
                    new ModelRequest(
                            new TaskReference("model", "1"),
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
            var response =
                    gateway.execute(
                                    request,
                                    CallOptions.within(Duration.ofSeconds(2))
                                            .withOperationKey("stable.key"))
                            .completion()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertEquals(
                    "stable.key",
                    ((AgentAction.Finish) response.action()).output().require("key", String.class));
        }
    }
}
