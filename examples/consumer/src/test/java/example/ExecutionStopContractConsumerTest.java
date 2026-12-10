package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ExecutionStopContractConsumerTest {
    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void installedJarWaitsForTheActualMethodAfterSdkCancellation(boolean write, boolean durable)
            throws Exception {
        assertTrue(
                ExecutionStopRecoveryTaskFactory.class
                        .getResource("ExecutionStopRecoveryTaskFactory.class")
                        .toString()
                        .startsWith("jar:"));
        var entered = new CompletableFuture<Void>();
        var release = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var replacements = new AtomicInteger();
        var queries = new AtomicInteger();
        var old = new TaskReference("consumer.execution", "1");
        var replacement = new TaskReference("consumer.execution.next", "1");
        ExecutionStopRecoveryTaskFactory factory =
                new ExecutionStopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    context.onCancellation(
                                            () -> {
                                                context.control().acknowledgeCancellation();
                                                cancelled.countDown();
                                            });
                                    entered.complete(null);
                                    try {
                                        while (release.getCount() != 0)
                                            try {
                                                release.await();
                                            } catch (InterruptedException ignored) {
                                            }
                                    } finally {
                                        exited.countDown();
                                    }
                                    return CompletableFuture.completedFuture(TaskOutcome.empty());
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {}

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        queries.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                exited.getCount() == 0
                                        ? StopRecoveryStatus.STOPPED_NO_EFFECT
                                        : StopRecoveryStatus.PENDING);
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory)
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        assertTrue(tasks.bind(old, Values.empty()).recoversExecutionStop());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                "1")))))
                        .build();
        var plannerRef = new TaskReference("consumer.execution.planner", "1");
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context ->
                                        entered.thenCompose(
                                                        value ->
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                PrepareEvolutionRequest
                                                                                        .stopping(
                                                                                                0,
                                                                                                Set
                                                                                                        .of(
                                                                                                                "target"),
                                                                                                Duration
                                                                                                        .ofSeconds(
                                                                                                                10))))
                                                .thenApply(
                                                        hold ->
                                                                TaskOutcome.evolving(
                                                                        Values.empty(),
                                                                        Values.empty(),
                                                                        GraphEvolutionRequest.patch(
                                                                                "consumer.execution.patch",
                                                                                hold,
                                                                                patch)));
        tasks.registerVersion(
                new TaskDescriptor(
                        plannerRef,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                planner);
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "consumer.execution",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node("target", List.of(), tasks.bind(old, Values.empty()))
                                        .evolvingNode(
                                                "planner",
                                                List.of(),
                                                policy,
                                                tasks.bind(plannerRef, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var configuration = MerakConfigurator.builder().workerThreads(2).queueCapacity(16).build();
        try (var store = new JdbcRunStore(data);
                var engine =
                        durable
                                ? MerakEngine.createAndStart(
                                        configuration.toBuilder()
                                                .extensions(new ExtensionRegistry())
                                                .durability(DurabilityOptions.using(store, graphs))
                                                .build())
                                : MerakEngine.createAndStart(configuration)) {
            try {
                var job =
                        MerakJob.of("consumer.execution", graph)
                                .withTimeout(Duration.ofSeconds(15));
                var handle =
                        durable
                                ? engine.submitDurable(job)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS)
                                : engine.submit(job);
                assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                assertEquals(1, exited.getCount());
                assertEquals(0, replacements.get());
                assertThrows(
                        TimeoutException.class,
                        () ->
                                handle.completion()
                                        .toCompletableFuture()
                                        .get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                assertTrue(exited.await(5, TimeUnit.SECONDS));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(1, replacements.get());
                assertEquals(0, queries.get());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void installedJarSeparatesSdkOnlyAndExecutionStopContractsAndKeepsTheOldConstructor() {
        var id = UUID.randomUUID();
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(id, "/", "target", 0, 0), 1, UUID.randomUUID(), 1, 1);
        var checkpoint =
                new TaskCheckpointView(
                        id,
                        1,
                        true,
                        Values.empty(),
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        java.util.Map.of());
        var legacy =
                new StopRecoveryRequest(
                        attempt,
                        2,
                        0,
                        Instant.now().plusSeconds(5),
                        checkpoint,
                        java.util.Optional.empty());
        assertTrue(legacy.execution().isEmpty());
        var facts = new StopExecutionSnapshot(false, false, 1, 0, false);
        assertFalse(facts.hasExited());
        var execution =
                new StopRecoveryRequest(
                        attempt, 2, 0, legacy.expiresAt(), checkpoint, Optional.of(facts));
        var validations = new AtomicInteger();
        var queries = new AtomicInteger();
        var reference = new TaskReference("consumer.sdk.only", "1");
        StopRecoveryTaskFactory sdkOnly =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        throw new AssertionError("Contract check created a task");
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        validations.incrementAndGet();
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        queries.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                StopRecoveryStatus.STOPPED_NO_EFFECT);
                    }
                };
        var binding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                sdkOnly)
                        .bind(reference, Values.empty());
        assertFalse(binding.recoversExecutionStop());
        assertTrue(binding.recoversStop());
        binding.validateStopRecovery(legacy);
        assertEquals(1, validations.get());
        assertThrows(IllegalStateException.class, () -> binding.validateStopRecovery(execution));
        var context = new StopRecoveryContext(execution, () -> false, action -> () -> {});
        assertThrows(IllegalStateException.class, () -> binding.recoverStop(context));
        assertEquals(1, validations.get());
        assertEquals(0, queries.get());
        assertThrows(
                IllegalArgumentException.class,
                () -> new StopExecutionSnapshot(false, false, -1, 0, false));
    }
}
