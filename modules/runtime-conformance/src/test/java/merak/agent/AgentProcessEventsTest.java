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

@Timeout(20)
class AgentProcessEventsTest {
    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(5)
                .maxToolCalls(8)
                .maxCallsPerTurn(4)
                .maxParallelTools(1)
                .maxInFlightRequests(2)
                .maxTokens(100)
                .maxEstimatedCostMicros(100)
                .modelTokenReservation(20)
                .modelCostReservationMicros(5)
                .modelTimeout(Duration.ofSeconds(5))
                .build();
    }

    private static ToolDescriptor descriptor(boolean approval) {
        return new ToolDescriptor(
                new TaskReference("search", "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(5),
                "search",
                1,
                2,
                Set.of(),
                approval,
                CancellationCapability.REQUEST_ONLY);
    }

    private static AgentDefinition definition(
            ModelClient model, ToolRegistry tools, AgentLimits limits) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                model,
                Values.of("credential", "secret_config"),
                "secret_system",
                tools,
                tools.descriptors().stream()
                        .map(ToolDescriptor::reference)
                        .collect(java.util.stream.Collectors.toSet()),
                Set.of(),
                ConfigurationSchema.anyObject(),
                limits,
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static CompletionStage<ModelResponse> response(AgentAction action) {
        return CompletableFuture.completedFuture(
                new ModelResponse(action, new ModelResponse.Usage(2, 3, 1)));
    }

    private static CompletionStage<ModelResponse> finish() {
        return response(new AgentAction.Finish(Values.of("answer", "secret_answer")));
    }

    private static ToolCall call(int index) {
        return new ToolCall(
                "call." + index,
                new TaskReference("search", "1"),
                Values.of("query", "secret_query"));
    }

    private static List<AgentEvent> events(JobHandle handle) {
        return handle.events().events().stream()
                .map(AgentEvent::from)
                .flatMap(Optional::stream)
                .toList();
    }

    private static long count(JobHandle handle, AgentEvent.Type type) {
        return events(handle).stream().filter(event -> event.type() == type).count();
    }

    private static AgentUsage usage(JobHandle handle) {
        return AgentEvent.latestUsage(handle).orElseThrow();
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static MerakEngine engine() {
        return MerakEngine.createAndStart(
                merak.RuntimeTestConfiguration.builder().eventHistoryCapacity(2048).build());
    }

    @Test
    void requestsCompletionsBudgetAndTerminalUseOriginalOrderedEventStreamWithoutBodies()
            throws Exception {
        var tool = descriptor(false);
        var registry =
                new ToolRegistry()
                        .register(
                                tool,
                                (call, context) ->
                                        CompletableFuture.completedFuture(
                                                Values.of("document", "secret_document")));
        var definition =
                definition(
                        (request, context) ->
                                context.attempt().node().iteration() == 1
                                        ? response(new AgentAction.CallTools(List.of(call(1))))
                                        : finish(),
                        registry,
                        limits());
        try (var engine = engine()) {
            var handle =
                    engine.submit(
                            AgentJobs.job("events", definition, AgentInput.goal("secret_goal")));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(2, count(handle, AgentEvent.Type.MODEL_REQUESTED));
            assertEquals(2, count(handle, AgentEvent.Type.MODEL_COMPLETED));
            assertEquals(1, count(handle, AgentEvent.Type.TOOL_REQUESTED));
            assertEquals(1, count(handle, AgentEvent.Type.TOOL_COMPLETED));
            assertEquals(1, count(handle, AgentEvent.Type.TERMINATED));
            assertTrue(count(handle, AgentEvent.Type.BUDGET_CHANGED) >= 6);
            var types = events(handle).stream().map(AgentEvent::type).toList();
            assertTrue(
                    types.indexOf(AgentEvent.Type.MODEL_REQUESTED)
                            < types.indexOf(AgentEvent.Type.MODEL_COMPLETED));
            assertTrue(
                    types.indexOf(AgentEvent.Type.TOOL_REQUESTED)
                            < types.indexOf(AgentEvent.Type.TOOL_COMPLETED));
            assertEquals(AgentEvent.Type.TERMINATED, types.get(types.size() - 1));
            assertEquals(AgentResult.from(result.result()).usage(), usage(handle));
            assertTrue(usage(handle).sealed());
            assertEquals(BigInteger.valueOf(4), usage(handle).spentEstimatedCostMicros());
            for (var event : handle.events().events()) {
                assertEquals(handle.id(), event.runId());
                if (event.taskEvent().isPresent()) {
                    assertTrue(event.attempt().isPresent());
                    assertEquals(handle.graphReference(), event.graphReference());
                }
                for (String secret :
                        List.of(
                                "secret_config",
                                "secret_system",
                                "secret_answer",
                                "secret_query",
                                "secret_document",
                                "secret_goal")) assertFalse(event.toString().contains(secret));
            }
        }
    }

    @Test
    void approvalWaitAndResumeAreObservableWithoutPublishingArguments() throws Exception {
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor(true),
                                (call, context) ->
                                        CompletableFuture.completedFuture(Values.empty()));
        var definition =
                definition(
                        (request, context) ->
                                context.attempt().node().iteration() == 1
                                        ? response(new AgentAction.CallTools(List.of(call(1))))
                                        : finish(),
                        registry,
                        limits());
        try (var engine = engine()) {
            var handle =
                    engine.submit(
                            AgentJobs.job("approval_events", definition, AgentInput.goal("query")));
            eventually(() -> !handle.waitSnapshots().isEmpty());
            var wait = handle.waitSnapshots().values().iterator().next();
            assertEquals(1, count(handle, AgentEvent.Type.WAIT_REQUESTED));
            assertEquals(0, count(handle, AgentEvent.Type.TOOL_REQUESTED));
            var event =
                    wait.event(
                            UUID.randomUUID(),
                            Values.copyOf(
                                    Map.of(
                                            "approved",
                                            true,
                                            "contentHash",
                                            wait.request()
                                                    .metadata()
                                                    .require("contentHash", String.class))));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(event).toCompletableFuture().get(4, TimeUnit.SECONDS).status());
            assertTrue(handle.await().isSucceed());
            assertEquals(1, count(handle, AgentEvent.Type.WAIT_RESUMED));
            assertEquals(1, count(handle, AgentEvent.Type.TOOL_COMPLETED));
            assertFalse(events(handle).toString().contains("secret_query"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"tokens", "cost"})
    void cumulativeBudgetFailureIsObservableAndNoFurtherModelRequestStarts(String kind)
            throws Exception {
        var bounds =
                limits().toBuilder()
                        .maxTokens(kind.equals("tokens") ? 24 : 100)
                        .maxEstimatedCostMicros(kind.equals("cost") ? 5 : 100)
                        .build();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        (request, context) -> {
                            calls.incrementAndGet();
                            return response(new AgentAction.Continue(Values.empty()));
                        },
                        new ToolRegistry(),
                        bounds);
        try (var engine = engine()) {
            var handle =
                    engine.submit(
                            AgentJobs.job("exhaustion", definition, AgentInput.goal("query")));
            assertFalse(handle.await().isSucceed());
            eventually(() -> usage(handle).sealed());
            assertEquals(1, calls.get());
            assertEquals(1, count(handle, AgentEvent.Type.MODEL_REQUESTED));
            assertEquals(1, count(handle, AgentEvent.Type.MODEL_COMPLETED));
            assertEquals(1, count(handle, AgentEvent.Type.TERMINATED));
            assertEquals(BigInteger.valueOf(5), usage(handle).spentTokens());
            assertEquals(BigInteger.ZERO, usage(handle).reservedTokens());
            assertEquals(0, usage(handle).inFlightRequests());
        }
    }

    @Test
    void overreportedUsageIsRetainedInFailureDiagnosticsAndCompletionEvent() throws Exception {
        var definition =
                definition(
                        (request, context) ->
                                CompletableFuture.completedFuture(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.empty()),
                                                new ModelResponse.Usage(30, 10, 9))),
                        new ToolRegistry(),
                        limits());
        try (var engine = engine()) {
            var handle =
                    engine.submit(
                            AgentJobs.job("overreport", definition, AgentInput.goal("query")));
            assertFalse(handle.await().isSucceed());
            eventually(() -> usage(handle).sealed());
            assertEquals(BigInteger.valueOf(40), usage(handle).spentTokens());
            assertEquals(BigInteger.valueOf(9), usage(handle).spentEstimatedCostMicros());
            var complete =
                    events(handle).stream()
                            .filter(event -> event.type() == AgentEvent.Type.MODEL_COMPLETED)
                            .findFirst()
                            .orElseThrow();
            assertEquals("FAILED", complete.metadata().require("status", String.class));
            assertEquals(
                    AgentBudgetExceededException.class.getName(),
                    complete.metadata().require("failureType", String.class));
        }
    }

    @Test
    void canceledToolBatchReleasesUnstartedReservationsAndLateUsageOnlyUpdatesLatestDiagnostic()
            throws Exception {
        var pending = new CompletableFuture<Values>();
        var started = new CountDownLatch(1);
        var launches = new AtomicInteger();
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor(false),
                                (call, context) -> {
                                    launches.incrementAndGet();
                                    started.countDown();
                                    return pending;
                                });
        var definition =
                definition(
                        (request, context) ->
                                response(
                                        new AgentAction.CallTools(
                                                List.of(call(1), call(2), call(3)))),
                        registry,
                        limits());
        try (var engine = engine()) {
            var handle =
                    engine.submit(
                            AgentJobs.job("cancel_batch", definition, AgentInput.goal("query")));
            assertTrue(started.await(4, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            eventually(
                    () ->
                            usage(handle).sealed()
                                    && usage(handle)
                                            .reservedEstimatedCostMicros()
                                            .equals(BigInteger.valueOf(2)));
            assertEquals(1, launches.get());
            assertEquals(3, usage(handle).toolCalls());
            assertEquals(1, usage(handle).uncertainRequests());
            assertEquals(1, usage(handle).inFlightRequests());
            var history = handle.events();
            var nodes = handle.nodeSnapshots();
            pending.complete(Values.of("late", "secret_late"));
            eventually(
                    () ->
                            usage(handle).inFlightRequests() == 0
                                    && engine.asyncOperationStatistics().inFlight() == 0);
            assertEquals(0, usage(handle).uncertainRequests());
            assertEquals(BigInteger.ZERO, usage(handle).reservedEstimatedCostMicros());
            assertEquals(BigInteger.valueOf(3), usage(handle).spentEstimatedCostMicros());
            assertEquals(history, handle.events());
            assertEquals(nodes, handle.nodeSnapshots());
            assertSame(result, handle.await());
        }
    }

    @Test
    void failedSdkWithUnknownBillingRetainsReservationButSealsTheRun() throws Exception {
        var definition =
                definition(
                        (request, context) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException("secret_provider_error")),
                        new ToolRegistry(),
                        limits());
        try (var engine = engine()) {
            var handle =
                    engine.submit(
                            AgentJobs.job("failed_billing", definition, AgentInput.goal("query")));
            assertFalse(handle.await().isSucceed());
            eventually(() -> usage(handle).sealed());
            assertEquals(0, usage(handle).inFlightRequests());
            assertEquals(1, usage(handle).uncertainRequests());
            assertEquals(BigInteger.valueOf(20), usage(handle).reservedTokens());
            assertFalse(events(handle).toString().contains("secret_provider_error"));
        }
    }

    @Test
    void duplicateSdkCallbackCannotDoubleAccountOrPublishDuplicateCompletions() throws Exception {
        var definition =
                definition(
                        (request, context) ->
                                new CompletableFuture<ModelResponse>() {
                                    @Override
                                    public CompletableFuture<ModelResponse> whenComplete(
                                            java.util.function.BiConsumer<
                                                            ? super ModelResponse,
                                                            ? super Throwable>
                                                    action) {
                                        var response =
                                                new ModelResponse(
                                                        new AgentAction.Finish(Values.empty()),
                                                        new ModelResponse.Usage(2, 3, 1));
                                        action.accept(response, null);
                                        action.accept(response, null);
                                        return this;
                                    }
                                },
                        new ToolRegistry(),
                        limits());
        try (var engine = engine()) {
            var handle =
                    engine.submit(AgentJobs.job("duplicate", definition, AgentInput.goal("query")));
            assertTrue(handle.await().isSucceed());
            assertEquals(1, count(handle, AgentEvent.Type.MODEL_COMPLETED));
            assertEquals(BigInteger.valueOf(5), usage(handle).spentTokens());
        }
    }
}
