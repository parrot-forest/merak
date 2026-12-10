package merak.agent;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class AgentBoundaryRuntimeTest {
    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(5)
                .maxToolCalls(8)
                .maxCallsPerTurn(4)
                .maxParallelTools(2)
                .maxInFlightRequests(2)
                .maxTokens(100)
                .maxEstimatedCostMicros(100)
                .modelTokenReservation(20)
                .modelCostReservationMicros(5)
                .modelTimeout(Duration.ofSeconds(5))
                .build();
    }

    private static AgentDefinition definition(
            ModelClient model, ToolRegistry registry, AgentLimits bounds) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                model,
                Values.empty(),
                "fixed rules",
                registry,
                registry.descriptors().stream()
                        .map(ToolDescriptor::reference)
                        .collect(java.util.stream.Collectors.toSet()),
                Set.of(),
                ConfigurationSchema.anyObject(),
                bounds,
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static ToolDescriptor tool(String name, String category) {
        return new ToolDescriptor(
                new TaskReference(name, "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(5),
                category,
                2,
                2,
                Set.of(),
                false,
                merak.agent.CancellationCapability.REQUEST_ONLY);
    }

    private static ToolCall call(String id, String name) {
        return new ToolCall(id, new TaskReference(name, "1"), Values.empty());
    }

    private static CompletionStage<ModelResponse> response(AgentAction action) {
        return CompletableFuture.completedFuture(
                new ModelResponse(action, new ModelResponse.Usage(2, 3, 1)));
    }

    private static CompletionStage<ModelResponse> finish() {
        return response(new AgentAction.Finish(Values.of("answer", 42)));
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static AgentUsage usage(JobHandle handle) {
        return AgentEvent.latestUsage(handle).orElseThrow();
    }

    @Test
    void differentToolsShareHostCategoryPermitsWithOrdinaryAsyncTasks() throws Exception {
        var read = new CompletableFuture<Values>();
        var write = new CompletableFuture<Values>();
        var opened = new CountDownLatch(2);
        var registry =
                new ToolRegistry()
                        .register(
                                tool("read", "search"),
                                (call, control) -> {
                                    opened.countDown();
                                    return read;
                                })
                        .register(
                                tool("write", "mock-write"),
                                (call, control) -> {
                                    opened.countDown();
                                    return write;
                                });
        var definition =
                definition(
                        (request, control) ->
                                control.attempt().node().iteration() == 1
                                        ? response(
                                                new AgentAction.CallTools(
                                                        List.of(
                                                                call("read.1", "read"),
                                                                call("write.1", "write"))))
                                        : finish(),
                        registry,
                        limits());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxInFlightAsyncOperations(3)
                                .asyncCategoryLimits(Map.of("search", 1, "mock-write", 1))
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("host_categories", definition, AgentInput.goal("query")));
            assertTrue(opened.await(4, TimeUnit.SECONDS));
            assertEquals(
                    Map.of("search", 1, "mock-write", 1),
                    engine.asyncOperationStatistics().inFlightByCategory());
            assertEquals(2, usage(handle).inFlightRequests());
            var ordinaryCalls = new AtomicInteger();
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "ordinary",
                                    List.of(),
                                    () ->
                                            new AsyncTask() {
                                                @Override
                                                public String operationCategory() {
                                                    return "search";
                                                }

                                                @Override
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    ordinaryCalls.incrementAndGet();
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.empty());
                                                }
                                            })
                            .build();
            assertFalse(
                    engine.submit(MerakJob.of("ordinary_competitor", graph)).await().isSucceed());
            assertEquals(0, ordinaryCalls.get());
            read.complete(Values.empty());
            write.complete(Values.empty());
            assertTrue(handle.await().isSucceed());
            assertEquals(2, usage(handle).toolCalls());
            assertEquals(BigInteger.valueOf(6), usage(handle).spentEstimatedCostMicros());
            eventually(() -> engine.asyncOperationStatistics().inFlight() == 0);
            assertTrue(engine.asyncOperationStatistics().rejected() > 0);
        } finally {
            read.complete(Values.empty());
            write.complete(Values.empty());
        }
    }

    @Test
    void categoryRejectionBeforeSdkStartReleasesThatPlannedToolCostWithoutCountingUnknownUsage()
            throws Exception {
        var pending = new CompletableFuture<Values>();
        var launched = new AtomicInteger();
        var registry =
                new ToolRegistry()
                        .register(
                                tool("search", "search"),
                                (call, context) -> {
                                    launched.incrementAndGet();
                                    return pending;
                                });
        var definition =
                definition(
                        (request, context) -> {
                            if (context.attempt().node().iteration() == 1)
                                return response(
                                        new AgentAction.CallTools(
                                                List.of(
                                                        call("first", "search"),
                                                        call("second", "search"))));
                            var tools =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                    == AgentMessage.Source.TOOL)
                                            .toList();
                            assertEquals(2, tools.size());
                            assertEquals(
                                    1,
                                    tools.stream()
                                            .filter(
                                                    message ->
                                                            message.content()
                                                                    .require("status", String.class)
                                                                    .equals("failed"))
                                            .count());
                            return finish();
                        },
                        registry,
                        limits());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .asyncCategoryLimits(Map.of("search", 1))
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "category_rejection", definition, AgentInput.goal("query")));
            eventually(
                    () -> launched.get() == 1 && engine.asyncOperationStatistics().rejected() == 1);
            pending.complete(Values.empty());
            assertTrue(handle.await().isSucceed());
            assertEquals(1, launched.get());
            assertEquals(0, usage(handle).uncertainRequests());
            assertEquals(BigInteger.ZERO, usage(handle).reservedEstimatedCostMicros());
            assertEquals(BigInteger.valueOf(4), usage(handle).spentEstimatedCostMicros());
        } finally {
            pending.complete(Values.empty());
        }
    }

    @Test
    void contextMessageLimitDropsOnlyOldHistoryAndPreservesFixedSystemAndNewestObservation()
            throws Exception {
        var bounds = limits().toBuilder().maxContextMessages(2).maxContextBytes(512).build();
        var definition =
                definition(
                        (request, control) -> {
                            int round = (int) control.attempt().node().iteration();
                            assertEquals(
                                    AgentMessage.Source.SYSTEM, request.context().get(0).source());
                            assertEquals(
                                    "fixed rules",
                                    request.context()
                                            .get(0)
                                            .content()
                                            .require("instructions", String.class));
                            assertTrue(request.context().size() <= 2);
                            if (round > 1)
                                assertEquals(
                                        round - 1,
                                        request.context()
                                                .get(1)
                                                .content()
                                                .require("round", Integer.class));
                            return round == 4
                                    ? finish()
                                    : response(new AgentAction.Continue(Values.of("round", round)));
                        },
                        new ToolRegistry(),
                        bounds);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("window_limit", definition, AgentInput.goal("query")));
            var result = handle.await();
            assertTrue(result.isSucceed());
            assertEquals(2, AgentResult.from(result.result()).droppedContextMessages());
            assertEquals(4, usage(handle).modelCalls());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"single_message", "utf8"})
    void oversizedNewestContextFailsBeforeAnotherModelCallInsteadOfDiscardingItsContent(String kind)
            throws Exception {
        var bounds =
                limits().toBuilder()
                        .maxContextMessages(kind.equals("single_message") ? 1 : 4)
                        .maxContextBytes(300)
                        .build();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        (request, context) -> {
                            calls.incrementAndGet();
                            return response(
                                    new AgentAction.Continue(
                                            Values.of("value", "\u4e2d".repeat(100))));
                        },
                        new ToolRegistry(),
                        bounds);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("window_overflow", definition, AgentInput.goal("query")));
            assertFalse(handle.await().isSucceed());
            eventually(() -> usage(handle).sealed());
            assertEquals(1, calls.get());
            assertEquals(0, usage(handle).inFlightRequests());
            assertEquals(BigInteger.ZERO, usage(handle).reservedTokens());
        }
    }

    @Test
    void oversizedToolOutputIsExplicitFailureDataAndDoesNotEnterModelContext() throws Exception {
        var registry =
                new ToolRegistry()
                        .register(
                                tool("search", "search"),
                                (call, context) ->
                                        CompletableFuture.completedFuture(
                                                Values.of(
                                                        "body",
                                                        "private_large_document".repeat(100))));
        var definition =
                definition(
                        (request, context) -> {
                            if (context.attempt().node().iteration() == 1)
                                return response(
                                        new AgentAction.CallTools(
                                                List.of(call("search.1", "search"))));
                            var observation =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                    == AgentMessage.Source.TOOL)
                                            .findFirst()
                                            .orElseThrow()
                                            .content();
                            assertEquals("failed", observation.require("status", String.class));
                            assertTrue(observation.get("value").isEmpty());
                            assertFalse(
                                    request.context()
                                            .toString()
                                            .contains("private_large_document"));
                            return finish();
                        },
                        registry,
                        limits().toBuilder().maxToolOutputBytes(128).build());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "large_tool_output", definition, AgentInput.goal("query")));
            assertTrue(handle.await().isSucceed());
            assertEquals(1, usage(handle).toolCalls());
            assertEquals(BigInteger.valueOf(4), usage(handle).spentEstimatedCostMicros());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void eventBytesAndContextBytesApplyIndependentlyToActualAwaitFlow(boolean exceedContext)
            throws Exception {
        var bounds =
                limits().toBuilder()
                        .maxContextBytes(512)
                        .maxEventBytes(exceedContext ? 4096 : 128)
                        .build();
        var models = new AtomicInteger();
        var definition =
                definition(
                        (request, context) -> {
                            if (models.incrementAndGet() == 1)
                                return response(
                                        new AgentAction.AwaitEvent(
                                                "event", List.of(), Duration.ofSeconds(5)));
                            assertTrue(
                                    request.context().stream()
                                            .anyMatch(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("answer")
                                                                            .isPresent()));
                            return finish();
                        },
                        new ToolRegistry(),
                        bounds);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("event_bounds", definition, AgentInput.goal("query")));
            eventually(() -> !handle.waitSnapshots().isEmpty());
            var wait = handle.waitSnapshots().values().iterator().next();
            if (!exceedContext) {
                var rejected = wait.event(UUID.randomUUID(), Values.of("answer", "x".repeat(200)));
                assertEquals(
                        EventReceipt.Status.INVALID_PAYLOAD,
                        handle.signal(rejected)
                                .toCompletableFuture()
                                .get(4, TimeUnit.SECONDS)
                                .status());
                assertEquals(1, models.get());
            }
            var event =
                    wait.event(
                            UUID.randomUUID(),
                            Values.of("answer", exceedContext ? "x".repeat(1000) : 42));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(event).toCompletableFuture().get(4, TimeUnit.SECONDS).status());
            assertEquals(!exceedContext, handle.await().isSucceed());
            eventually(() -> usage(handle).sealed());
            assertEquals(exceedContext ? 1 : 2, models.get());
        }
    }

    @Test
    void cancellationRacingRealSdkCompletionAlwaysSealsAndSettlesUsageExactlyOnce()
            throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            try {
                for (int i = 0; i < 40; i++) {
                    var pending = new CompletableFuture<ModelResponse>();
                    var entered = new CountDownLatch(1);
                    var definition =
                            definition(
                                    (request, context) -> {
                                        entered.countDown();
                                        return pending;
                                    },
                                    new ToolRegistry(),
                                    limits());
                    var handle =
                            engine.submit(
                                    AgentJobs.job(
                                            "cancel_completion_race",
                                            definition,
                                            AgentInput.goal("query")));
                    assertTrue(entered.await(4, TimeUnit.SECONDS));
                    var start = new CountDownLatch(1);
                    var cancel =
                            racers.submit(
                                    () -> {
                                        await(start);
                                        handle.cancel();
                                    });
                    var complete =
                            racers.submit(
                                    () -> {
                                        await(start);
                                        pending.complete(
                                                new ModelResponse(
                                                        new AgentAction.Finish(Values.empty()),
                                                        new ModelResponse.Usage(2, 3, 1)));
                                    });
                    start.countDown();
                    cancel.get(4, TimeUnit.SECONDS);
                    complete.get(4, TimeUnit.SECONDS);
                    var result = handle.await();
                    assertTrue(
                            result.status() == MerakJobResult.Status.CANCELLED
                                    || result.status() == MerakJobResult.Status.SUCCEEDED);
                    eventually(
                            () ->
                                    usage(handle).sealed()
                                            && usage(handle).inFlightRequests() == 0
                                            && engine.asyncOperationStatistics().inFlight() == 0);
                    assertEquals(BigInteger.valueOf(5), usage(handle).spentTokens());
                    assertEquals(BigInteger.valueOf(1), usage(handle).spentEstimatedCostMicros());
                    assertEquals(0, usage(handle).uncertainRequests());
                    assertEquals(BigInteger.ZERO, usage(handle).reservedTokens());
                    assertEquals(1, usage(handle).modelCalls());
                }
            } finally {
                racers.shutdownNow();
                assertTrue(racers.awaitTermination(4, TimeUnit.SECONDS));
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(4, TimeUnit.SECONDS));
        } catch (InterruptedException error) {
            throw new AssertionError(error);
        }
    }
}
