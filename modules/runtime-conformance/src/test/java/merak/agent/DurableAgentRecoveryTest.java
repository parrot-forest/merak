package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

/** 实际AgentJobs、JDBC及两次引擎运行；供应商为有真实按键效果/epoch围栏的确定性替身。 */
@Timeout(35)
class DurableAgentRecoveryTest {
    enum WaitingEnd {
        CANCEL,
        DEADLINE,
        CLOSE,
        EXPIRED_WHILE_SUSPENDED
    }

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .maxInFlightAsyncOperations(1)
                    .build();

    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(5)
                .maxTokens(1000)
                .maxEstimatedCostMicros(1000)
                .modelTokenReservation(20)
                .modelCostReservationMicros(5)
                .modelTimeout(Duration.ofSeconds(20))
                .deadline(Duration.ofSeconds(30))
                .build();
    }

    private static JdbcRunStore store() {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(data);
    }

    private static AgentDefinition definition(ModelClient model, ToolRegistry tools) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                model,
                Values.empty(),
                "rules",
                tools,
                tools.descriptors().stream()
                        .map(ToolDescriptor::reference)
                        .collect(java.util.stream.Collectors.toSet()),
                Set.of("write"),
                ConfigurationSchema.anyObject(),
                limits(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static GraphRegistry graphs(AgentDefinition definition) {
        var graphs = new GraphRegistry();
        graphs.publish("agent", "1", "handlers.1", AgentJobs.graph(definition), null);
        return graphs;
    }

    private static MerakEngine engine(JdbcRunStore store, GraphRegistry graphs) {
        return MerakEngine.createAndStart(
                CONFIG.toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, graphs))
                        .build());
    }

    private static void worker() {
        assertTrue(
                Thread.currentThread()
                        .getName()
                        .startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(6),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static AgentSessionState state(
            MerakEngine engine, JobHandle handle, long epoch, AgentDefinition definition)
            throws Exception {
        return state(engine, handle.id(), epoch, definition);
    }

    private static AgentSessionState state(
            MerakEngine engine, UUID id, long epoch, AgentDefinition definition) throws Exception {
        var data =
                engine.terminalTaskState(id, epoch)
                        .read(AgentSessionAccess.KEY)
                        .toCompletableFuture()
                        .get(6, TimeUnit.SECONDS)
                        .data();
        return AgentSessionState.restore(
                data.require("contract", String.class),
                definition.limits(),
                definition.tools().descriptors(),
                data);
    }

    private static final class ModelProvider implements ReconcilingModelClient {
        final AgentOperationResolution.Status resolution;
        final Map<String, ModelResponse> committed = new HashMap<>();
        final Map<String, Long> fences = new HashMap<>();
        final AtomicInteger invokes = new AtomicInteger(),
                queries = new AtomicInteger(),
                effects = new AtomicInteger();
        final CompletableFuture<ModelResponse> lost = new CompletableFuture<>();
        final CountDownLatch started = new CountDownLatch(1);
        AgentCallContext original;

        ModelProvider(AgentOperationResolution.Status resolution) {
            this.resolution = resolution;
        }

        @Override
        public TaskReference recoveryReference() {
            return new TaskReference("provider.query", "1");
        }

        synchronized ModelResponse commit(AgentCallContext context) {
            if (context.attempt().ownerEpoch() < fences.getOrDefault(context.operationKey(), 0L))
                throw new IllegalStateException("Stale provider owner");
            return committed.computeIfAbsent(
                    context.operationKey(),
                    key -> {
                        effects.incrementAndGet();
                        return new ModelResponse(
                                new AgentAction.Finish(Values.of("answer", 42)),
                                new ModelResponse.Usage(7, 4, 3));
                    });
        }

        @Override
        public synchronized CompletionStage<ModelResponse> complete(
                ModelRequest request, AgentCallContext context) {
            worker();
            assertEquals(1, request.usage().modelCalls());
            int call = invokes.incrementAndGet();
            if (call == 1) {
                original = context;
                if (resolution != AgentOperationResolution.Status.NOT_STARTED) commit(context);
                started.countDown();
                return lost;
            }
            return CompletableFuture.completedStage(commit(context));
        }

        @Override
        public synchronized CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                ModelRequest request, AgentCallContext context) {
            worker();
            queries.incrementAndGet();
            assertEquals(original.operationKey(), context.operationKey());
            assertEquals(original.attempt().id(), context.attempt().id());
            assertTrue(context.attempt().ownerEpoch() > original.attempt().ownerEpoch());
            assertEquals(request.usage().modelCalls(), 1);
            fences.put(context.operationKey(), context.attempt().ownerEpoch());
            return CompletableFuture.completedStage(
                    switch (resolution) {
                        case COMPLETED ->
                                AgentOperationResolution.completed(
                                        committed.get(context.operationKey()));
                        case NOT_STARTED -> AgentOperationResolution.notStarted();
                        case UNKNOWN -> AgentOperationResolution.unknown();
                    });
        }
    }

    @ParameterizedTest
    @EnumSource(AgentOperationResolution.Status.class)
    void actualModelResumesByQueryWithoutDuplicatingBudgetOrUnknownEffects(
            AgentOperationResolution.Status resolution) throws Exception {
        var provider = new ModelProvider(resolution);
        var definition = definition(provider, new ToolRegistry());
        var firstGraphs = graphs(definition);
        UUID id;
        try (var store = store()) {
            try (var first = engine(store, firstGraphs)) {
                var handle =
                        first.submitDurable(
                                        AgentJobs.job(
                                                "model",
                                                firstGraphs.resolveVersion("agent", "1"),
                                                AgentInput.goal("answer")))
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS);
                assertTrue(provider.started.await(6, TimeUnit.SECONDS));
                eventually(
                        () ->
                                handle.nodeSnapshots().values().stream()
                                        .anyMatch(
                                                node ->
                                                        node.identity().nodeId().equals("model")
                                                                && node.state()
                                                                        == NodeState.ASYNC_WAIT));
                id = handle.id();
                first.suspend(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
            }
            try (var resumed = engine(store, graphs(definition))) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                var result = handle.await();
                assertEquals(
                        resolution == AgentOperationResolution.Status.UNKNOWN
                                ? MerakJobResult.Status.FAILED
                                : MerakJobResult.Status.SUCCEEDED,
                        result.status(),
                        () -> String.valueOf(result.cause()));
                eventually(() -> AgentEvent.latestUsage(handle).orElseThrow().sealed());
                var saved = state(resumed, handle, 2, definition);
                assertEquals(1, saved.usage().modelCalls());
                assertEquals(1, provider.queries.get());
                assertEquals(
                        resolution == AgentOperationResolution.Status.NOT_STARTED ? 2 : 1,
                        provider.invokes.get());
                assertEquals(
                        resolution == AgentOperationResolution.Status.UNKNOWN ? 1 : 0,
                        saved.usage().uncertainRequests());
                assertEquals(
                        resolution == AgentOperationResolution.Status.UNKNOWN
                                ? BigInteger.ZERO
                                : BigInteger.valueOf(11),
                        saved.usage().spentTokens());
                if (resolution == AgentOperationResolution.Status.UNKNOWN) {
                    assertEquals("UNKNOWN_EFFECT", result.cause().getMessage());
                    assertEquals(BigInteger.valueOf(20), saved.usage().reservedTokens());
                } else {
                    assertEquals(
                            42,
                            AgentResult.from(result.result())
                                    .output()
                                    .require("answer", Integer.class));
                    assertEquals(1, provider.effects.get());
                }
                var model =
                        handle.nodeSnapshots().values().stream()
                                .filter(node -> node.identity().nodeId().equals("model"))
                                .findFirst()
                                .orElseThrow();
                assertEquals(
                        resolution == AgentOperationResolution.Status.NOT_STARTED ? 2 : 1,
                        model.attemptsStarted());
                assertThrows(IllegalStateException.class, () -> provider.commit(provider.original));
                var record = store.load(id).orElseThrow();
                provider.lost.complete(
                        new ModelResponse(
                                new AgentAction.Finish(Values.empty()),
                                new ModelResponse.Usage(9, 9, 4)));
                assertEquals(record, store.load(id).orElseThrow());
                eventually(() -> resumed.asyncOperationStatistics().inFlight() == 0);
            }
        }
    }

    private static ToolDescriptor tool(boolean approval) {
        return new ToolDescriptor(
                new TaskReference("mock.write", "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.WRITE,
                TaskDescriptor.Recovery.RECONCILE,
                Duration.ofSeconds(20),
                "write",
                1,
                2,
                Set.of("write"),
                approval,
                merak.agent.CancellationCapability.REQUEST_ONLY);
    }

    private static final class ToolProvider implements ReconcilingToolClient {
        final AgentOperationResolution.Status resolution;
        final CompletableFuture<Values> lost = new CompletableFuture<>();
        final CountDownLatch started = new CountDownLatch(1);
        final AtomicInteger invokes = new AtomicInteger(),
                queries = new AtomicInteger(),
                effects = new AtomicInteger();
        final Map<String, Values> committed = new HashMap<>();
        AgentCallContext original;

        ToolProvider(AgentOperationResolution.Status resolution) {
            this.resolution = resolution;
        }

        @Override
        public TaskReference recoveryReference() {
            return new TaskReference("tool.query", "1");
        }

        @Override
        public synchronized CompletionStage<Values> invoke(
                ToolCall call, AgentCallContext context) {
            worker();
            if (invokes.incrementAndGet() == 1) {
                original = context;
                if (resolution != AgentOperationResolution.Status.NOT_STARTED) {
                    committed.put(context.operationKey(), Values.of("answer", 42));
                    effects.incrementAndGet();
                }
                started.countDown();
                return lost;
            }
            assertTrue(context.attempt().ownerEpoch() > original.attempt().ownerEpoch());
            effects.incrementAndGet();
            return CompletableFuture.completedStage(Values.of("answer", 42));
        }

        @Override
        public synchronized CompletionStage<AgentOperationResolution<Values>> reconcile(
                ToolCall call, AgentCallContext context) {
            worker();
            assertEquals(original.operationKey(), context.operationKey());
            queries.incrementAndGet();
            return CompletableFuture.completedStage(
                    switch (resolution) {
                        case COMPLETED ->
                                AgentOperationResolution.completed(
                                        committed.get(context.operationKey()));
                        case NOT_STARTED -> AgentOperationResolution.notStarted();
                        case UNKNOWN -> AgentOperationResolution.unknown();
                    });
        }
    }

    private static ReconcilingModelClient immediateModel(AtomicInteger calls) {
        return new ReconcilingModelClient() {
            @Override
            public TaskReference recoveryReference() {
                return new TaskReference("immediate.query", "1");
            }

            @Override
            public CompletionStage<ModelResponse> complete(
                    ModelRequest request, AgentCallContext context) {
                worker();
                calls.incrementAndGet();
                var action =
                        context.attempt().node().iteration() == 1
                                ? new AgentAction.CallTools(
                                        List.of(
                                                new ToolCall(
                                                        "one",
                                                        tool(false).reference(),
                                                        Values.of("value", 42))))
                                : new AgentAction.Finish(Values.of("answer", 42));
                return CompletableFuture.completedStage(
                        new ModelResponse(action, new ModelResponse.Usage(2, 3, 1)));
            }

            @Override
            public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                    ModelRequest request, AgentCallContext context) {
                throw new AssertionError("Completed model must not be queried again");
            }
        };
    }

    @ParameterizedTest
    @EnumSource(AgentOperationResolution.Status.class)
    void actualToolResumesThePersistedBatchSlotAndUnknownStopsFurtherModelCalls(
            AgentOperationResolution.Status resolution) throws Exception {
        var provider = new ToolProvider(resolution);
        var models = new AtomicInteger();
        var definition =
                definition(
                        immediateModel(models), new ToolRegistry().register(tool(false), provider));
        var firstGraphs = graphs(definition);
        UUID id;
        try (var store = store()) {
            try (var first = engine(store, firstGraphs)) {
                var handle =
                        first.submitDurable(
                                        AgentJobs.job(
                                                "tool",
                                                firstGraphs.resolveVersion("agent", "1"),
                                                AgentInput.goal("answer")))
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS);
                assertTrue(provider.started.await(6, TimeUnit.SECONDS));
                eventually(
                        () ->
                                handle.nodeSnapshots().values().stream()
                                        .anyMatch(
                                                node ->
                                                        node.identity().nodeId().equals("tool.0")
                                                                && node.state()
                                                                        == NodeState.ASYNC_WAIT));
                id = handle.id();
                first.suspend(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
            }
            try (var resumed = engine(store, graphs(definition))) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                var result = handle.await();
                assertEquals(
                        resolution == AgentOperationResolution.Status.UNKNOWN
                                ? MerakJobResult.Status.FAILED
                                : MerakJobResult.Status.SUCCEEDED,
                        result.status(),
                        () -> String.valueOf(result.cause()));
                eventually(() -> AgentEvent.latestUsage(handle).orElseThrow().sealed());
                var saved = state(resumed, handle, 2, definition);
                assertEquals(1, saved.usage().toolCalls());
                assertEquals(1, provider.queries.get());
                assertEquals(
                        resolution == AgentOperationResolution.Status.NOT_STARTED ? 2 : 1,
                        provider.invokes.get());
                assertEquals(
                        resolution == AgentOperationResolution.Status.UNKNOWN ? 1 : 2,
                        models.get());
                assertEquals(
                        resolution == AgentOperationResolution.Status.UNKNOWN ? 1 : 0,
                        saved.usage().uncertainRequests());
                if (resolution != AgentOperationResolution.Status.UNKNOWN) {
                    assertEquals(1, provider.effects.get());
                    assertEquals(BigInteger.valueOf(4), saved.usage().spentEstimatedCostMicros());
                }
                var record = store.load(id).orElseThrow();
                provider.lost.complete(Values.of("late", 99));
                assertEquals(record, store.load(id).orElseThrow());
                eventually(() -> resumed.asyncOperationStatistics().inFlight() == 0);
            }
        }
    }

    @Test
    void actualApprovalSurvivesSuspendAndConsumesOnlyTheRestoredOwnerEvent() throws Exception {
        var models = new AtomicInteger();
        var invokes = new AtomicInteger();
        var client =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("approval.query", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
                        worker();
                        invokes.incrementAndGet();
                        return CompletableFuture.completedStage(Values.of("answer", 42));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) {
                        throw new AssertionError("Unstarted approval does not require SDK query");
                    }
                };
        var definition =
                definition(immediateModel(models), new ToolRegistry().register(tool(true), client));
        var firstGraphs = graphs(definition);
        UUID id;
        WaitEvent old;
        try (var store = store()) {
            try (var first = engine(store, firstGraphs)) {
                var handle =
                        first.submitDurable(
                                        AgentJobs.job(
                                                "approval",
                                                firstGraphs.resolveVersion("agent", "1"),
                                                AgentInput.goal("answer")))
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS);
                var wait = waiting(handle);
                id = handle.id();
                old =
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
                first.suspend(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertEquals(0, invokes.get());
            }
            try (var resumed = engine(store, graphs(definition))) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(old).toCompletableFuture().get(6, TimeUnit.SECONDS).status());
                assertEquals(0, invokes.get());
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
                        handle.signal(event)
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS)
                                .status());
                assertTrue(handle.await().isSucceed());
                assertEquals(1, invokes.get());
                assertEquals(2, models.get());
                assertEquals(
                        EventReceipt.Status.DUPLICATE,
                        handle.signal(event)
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS)
                                .status());
                assertEquals(1, state(resumed, handle, 2, definition).usage().toolCalls());
            }
        }
    }

    @Test
    void
            checkpointEventsAndArchiveKeepPublicInputWithoutSerializingHostCredentialsOrPrivateModelState()
                    throws Exception {
        String credential = "HOST-CREDENTIAL-" + UUID.randomUUID();
        String privateReasoning = "PRIVATE-MODEL-STATE-" + UUID.randomUUID();
        var calls = new AtomicInteger();
        var provider =
                new ReconcilingModelClient() {
                    private final Map<String, String> hostState =
                            Map.of("credential", credential, "privateReasoning", privateReasoning);

                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("private.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        worker();
                        assertEquals(credential, hostState.get("credential"));
                        assertEquals(privateReasoning, hostState.get("privateReasoning"));
                        assertEquals("public-goal", request.goal());
                        calls.incrementAndGet();
                        AgentAction action =
                                context.attempt().node().iteration() == 1
                                        ? new AgentAction.AwaitEvent(
                                                "continue", List.of(), Duration.ofSeconds(20))
                                        : new AgentAction.Finish(Values.of("answer", 42));
                        return CompletableFuture.completedStage(
                                new ModelResponse(action, new ModelResponse.Usage(2, 3, 1)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Completed response must not be queried");
                    }
                };
        var definition = definition(provider, new ToolRegistry());
        UUID id;
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var input =
                new AgentInput(
                        "public-goal",
                        List.of(
                                new AgentMessage(
                                        AgentMessage.Source.RETRIEVAL,
                                        Values.of("source", "public-material")),
                                new AgentMessage(
                                        AgentMessage.Source.ARTIFACT,
                                        Values.of("ref", "artifact:public"))));
        try (var store = store()) {
            var firstGraphs = graphs(definition);
            try (var first = engine(store, firstGraphs)) {
                var handle =
                        first.submitDurable(
                                        AgentJobs.job(
                                                "privacy",
                                                firstGraphs.resolveVersion("agent", "1"),
                                                input))
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS);
                waiting(handle);
                id = handle.id();
                first.suspend(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                String data =
                        json.writeValueAsString(store.load(id).orElseThrow().checkpoint().asMap());
                assertTrue(data.contains("public-goal"));
                assertTrue(data.contains("public-material"));
                assertTrue(data.contains("artifact:public"));
                assertFalse(data.contains(credential));
                assertFalse(data.contains(privateReasoning));
                assertFalse(handle.plan().orElseThrow().toJson().contains("public-goal"));
                assertFalse(handle.plan().orElseThrow().toJson().contains(credential));
            }
            try (var resumed = engine(store, graphs(definition))) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(1, calls.get());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(
                                        wait.event(
                                                UUID.randomUUID(), Values.of("public-event", true)))
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS)
                                .status());
                assertEquals(
                        42,
                        AgentResult.from(handle.await().result())
                                .output()
                                .require("answer", Integer.class));
                assertEquals(2, calls.get());
                String data =
                        json.writeValueAsString(store.load(id).orElseThrow().checkpoint().asMap());
                assertFalse(data.contains(credential));
                assertFalse(data.contains(privateReasoning));
                String events =
                        json.writeValueAsString(
                                handle.events().events().stream()
                                        .map(
                                                event ->
                                                        Map.of(
                                                                "state",
                                                                event.state(),
                                                                "metadata",
                                                                event.taskEvent()
                                                                        .map(
                                                                                taskEvent ->
                                                                                        taskEvent
                                                                                                .metadata()
                                                                                                .asMap())
                                                                        .orElse(Map.of())))
                                        .toList());
                assertFalse(events.contains(credential));
                assertFalse(events.contains(privateReasoning));
                for (; ; ) {
                    var page = store.pendingEvents(id, 0, 128);
                    if (page.isEmpty()) break;
                    for (var event : page) {
                        String payload = json.writeValueAsString(event.metadata().asMap());
                        assertFalse(payload.contains(credential));
                        assertFalse(payload.contains(privateReasoning));
                        assertTrue(store.acknowledge(id, 2, event.eventId()));
                    }
                }
                var run = store.load(id).orElseThrow();
                var archive =
                        store.prepareArchive(id, run.revision(), run.ownerEpoch()).orElseThrow();
                try (var zip =
                        new java.util.zip.ZipInputStream(
                                new java.io.ByteArrayInputStream(archive.encoded()))) {
                    int entries = 0;
                    while (zip.getNextEntry() != null) {
                        String document =
                                new String(
                                        zip.readAllBytes(),
                                        java.nio.charset.StandardCharsets.UTF_8);
                        assertFalse(document.contains(credential));
                        assertFalse(document.contains(privateReasoning));
                        entries++;
                    }
                    assertEquals(2, entries);
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(WaitingEnd.class)
    void recoveredApprovalSealsItsSessionWithoutExecutingAnyFurtherTask(WaitingEnd end)
            throws Exception {
        var models = new AtomicInteger();
        var invokes = new AtomicInteger();
        var client =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("approval.query", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
                        invokes.incrementAndGet();
                        return CompletableFuture.completedStage(Values.empty());
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) {
                        throw new AssertionError("Unstarted approval must not query the provider");
                    }
                };
        var definition =
                definition(immediateModel(models), new ToolRegistry().register(tool(true), client));
        var firstGraphs = graphs(definition);
        UUID id;
        try (var store = store()) {
            try (var first = engine(store, firstGraphs)) {
                var job =
                        AgentJobs.job(
                                "approval_end",
                                firstGraphs.resolveVersion("agent", "1"),
                                AgentInput.goal("answer"));
                if (end == WaitingEnd.DEADLINE || end == WaitingEnd.EXPIRED_WHILE_SUSPENDED)
                    job = job.withTimeout(Duration.ofSeconds(2));
                var handle =
                        first.submitDurable(job).toCompletableFuture().get(6, TimeUnit.SECONDS);
                waiting(handle);
                id = handle.id();
                first.suspend(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
            }
            if (end == WaitingEnd.EXPIRED_WHILE_SUSPENDED) {
                var expiry = store.load(id).orElseThrow().deadline().orElseThrow();
                while (java.time.Instant.now().isBefore(expiry.plusMillis(50))) Thread.sleep(5);
            }
            try (var resumed = engine(store, graphs(definition))) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                if (end != WaitingEnd.EXPIRED_WHILE_SUSPENDED) waiting(handle);
                if (end == WaitingEnd.CANCEL) handle.cancel();
                else if (end == WaitingEnd.CLOSE) resumed.close();
                assertEquals(
                        end == WaitingEnd.DEADLINE || end == WaitingEnd.EXPIRED_WHILE_SUSPENDED
                                ? MerakJobResult.Status.TIMED_OUT
                                : MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS)
                                .status());
                eventually(
                        () -> AgentEvent.latestUsage(handle).map(AgentUsage::sealed).orElse(false));
                var usage = AgentEvent.latestUsage(handle).orElseThrow();
                assertEquals(1, usage.modelCalls());
                assertEquals(0, usage.toolCalls());
                assertEquals(0, usage.uncertainRequests());
                assertEquals(0, invokes.get());
                assertEquals(1, models.get());
                assertEquals(BigInteger.valueOf(5), usage.spentTokens());
            }
            try (var reader = engine(store, graphs(definition))) {
                assertTrue(state(reader, id, 2, definition).usage().sealed());
            }
        }
    }
}
