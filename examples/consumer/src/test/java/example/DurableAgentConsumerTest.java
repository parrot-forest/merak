package example;

import merak.*;
import merak.agent.*;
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
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class DurableAgentConsumerTest {
    @Test
    void installedJarSealsRecoveredWaitingAgentBeforePublishingCancellation() throws Exception {
        assertTrue(
                FinalizingTaskFactory.class
                        .getResource("FinalizingTaskFactory.class")
                        .toString()
                        .startsWith("jar:"));
        var models = new AtomicInteger();
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("waiting.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        models.incrementAndGet();
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.AwaitEvent(
                                                "continue", List.of(), Duration.ofSeconds(20)),
                                        new ModelResponse.Usage(2, 3, 1)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Committed model must not be queried");
                    }
                };
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        model,
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var graphs = new GraphRegistry();
        var published =
                graphs.publish("waiting", "1", "handlers.1", AgentJobs.graph(definition), null);
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        UUID id;
        try (var store = new JdbcRunStore(data)) {
            try (var first =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        first.submitDurable(
                                        AgentJobs.job(
                                                "waiting", published, AgentInput.goal("answer")))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6),
                        () -> {
                            while (handle.waitSnapshots().isEmpty()) Thread.sleep(1);
                        });
                id = handle.id();
                first.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            try (var resumed =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = resumed.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6),
                        () -> {
                            while (handle.waitSnapshots().isEmpty()) Thread.sleep(1);
                        });
                handle.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                var usage = AgentEvent.latestUsage(handle).orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(BigInteger.valueOf(5), usage.spentTokens());
                assertEquals(1, models.get());
                assertEquals(RunState.CANCELLED, store.load(id).orElseThrow().state());
                assertTrue(handle.taskDiagnostics().isEmpty());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(AgentOperationResolution.Status.class)
    void installedJarUsesExplicitProviderFactsAndOriginalBudgetAcrossOwners(
            AgentOperationResolution.Status status) throws Exception {
        verifyRecovery(status, false);
    }

    @Test
    void installedJarDoesNotTreatProviderRetryableExceptionAsProofOfNoEffect() throws Exception {
        verifyRecovery(AgentOperationResolution.Status.UNKNOWN, true);
    }

    private void verifyRecovery(AgentOperationResolution.Status status, boolean queryFailure)
            throws Exception {
        assertTrue(
                ReconcilingModelClient.class
                        .getResource("ReconcilingModelClient.class")
                        .toString()
                        .startsWith("jar:"));
        var invokes = new AtomicInteger();
        var queries = new AtomicInteger();
        var effects = new AtomicInteger();
        var started = new CountDownLatch(1);
        var original = new AtomicReference<AgentCallContext>();
        var lost = new CompletableFuture<ModelResponse>();
        var response =
                new ModelResponse(
                        new AgentAction.Finish(Values.of("answer", 42)),
                        new ModelResponse.Usage(2, 3, 1));
        var client =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        assertTrue(Thread.currentThread().getName().startsWith("merak-worker-"));
                        if (invokes.incrementAndGet() == 1) {
                            original.set(context);
                            if (status != AgentOperationResolution.Status.NOT_STARTED)
                                effects.incrementAndGet();
                            started.countDown();
                            return lost;
                        }
                        effects.incrementAndGet();
                        return CompletableFuture.completedStage(response);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        assertTrue(Thread.currentThread().getName().startsWith("merak-worker-"));
                        queries.incrementAndGet();
                        assertEquals(original.get().operationKey(), context.operationKey());
                        assertEquals(original.get().attempt().id(), context.attempt().id());
                        assertEquals(2, context.attempt().ownerEpoch());
                        if (queryFailure)
                            return CompletableFuture.failedStage(
                                    new RetryableTaskException("provider failure"));
                        return CompletableFuture.completedStage(
                                switch (status) {
                                    case COMPLETED -> AgentOperationResolution.completed(response);
                                    case NOT_STARTED -> AgentOperationResolution.notStarted();
                                    case UNKNOWN -> AgentOperationResolution.unknown();
                                });
                    }
                };
        var limits =
                AgentLimits.defaults().toBuilder()
                        .maxTokens(100)
                        .maxEstimatedCostMicros(100)
                        .modelTokenReservation(20)
                        .modelCostReservationMicros(5)
                        .modelTimeout(Duration.ofSeconds(20))
                        .deadline(Duration.ofSeconds(25))
                        .build();
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        client,
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        limits,
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var graphs = new GraphRegistry();
        var published =
                graphs.publish("agent", "1", "handlers.1", AgentJobs.graph(definition), null);
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config =
                MerakConfigurator.builder()
                        .workerThreads(1)
                        .maxMaterializedNodes(1)
                        .maxInFlightAsyncOperations(1)
                        .build();
        UUID id;
        try (var store = new JdbcRunStore(data)) {
            try (var first =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        first.submitDurable(
                                        AgentJobs.job(
                                                "recover", published, AgentInput.goal("answer")))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                assertTrue(started.await(7, TimeUnit.SECONDS));
                id = handle.id();
                first.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            try (var resumed =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = resumed.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var result = handle.completion().toCompletableFuture().get(7, TimeUnit.SECONDS);
                boolean unknown = status == AgentOperationResolution.Status.UNKNOWN;
                assertEquals(
                        unknown ? MerakJobResult.Status.FAILED : MerakJobResult.Status.SUCCEEDED,
                        result.status());
                if (unknown)
                    assertEquals(
                            queryFailure ? "SDK_RETRY_NOT_AUTHORIZED" : "UNKNOWN_EFFECT",
                            result.cause().getMessage());
                else
                    assertEquals(
                            42,
                            AgentResult.from(result.result())
                                    .output()
                                    .require("answer", Integer.class));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (!AgentEvent.latestUsage(handle)
                                    .map(AgentUsage::sealed)
                                    .orElse(false)) Thread.sleep(1);
                        });
                var usage = AgentEvent.latestUsage(handle).orElseThrow();
                assertEquals(1, usage.modelCalls());
                assertEquals(unknown ? 1 : 0, usage.uncertainRequests());
                assertEquals(
                        unknown ? BigInteger.valueOf(20) : BigInteger.ZERO, usage.reservedTokens());
                assertEquals(
                        unknown ? BigInteger.ZERO : BigInteger.valueOf(5), usage.spentTokens());
                assertEquals(1, queries.get());
                assertEquals(
                        status == AgentOperationResolution.Status.NOT_STARTED ? 2 : 1,
                        invokes.get());
                assertEquals(1, effects.get());
                var stored = store.load(id).orElseThrow();
                lost.complete(response);
                assertEquals(stored, store.load(id).orElseThrow());
            }
        }
    }
}
