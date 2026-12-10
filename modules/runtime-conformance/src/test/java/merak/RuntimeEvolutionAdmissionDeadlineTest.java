package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimeEvolutionAdmissionDeadlineTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static GraphDocument document() {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "unit",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                UNIT.type(),
                                                                "version",
                                                                UNIT.version())))))));
    }

    private static GraphEvolutionPolicy policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(UNIT)
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                .build();
    }

    private static TaskRegistry tasks(AtomicInteger factories) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                UNIT,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            factories.incrementAndGet();
                            return context -> context.setResult("answer", 42);
                        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waitingForTheBorrowedCompilerCannotOutliveTheAdmissionDeadline(boolean outcome)
            throws Exception {
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var factories = new AtomicInteger();
        var compiler =
                new ThreadPoolExecutor(
                        1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16));
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks(factories)),
                                () ->
                                        context -> {
                                            compiler.execute(
                                                    () -> {
                                                        entered.countDown();
                                                        try {
                                                            release.await();
                                                        } catch (InterruptedException stopped) {
                                                            Thread.currentThread().interrupt();
                                                        }
                                                    });
                                            assertTrue(entered.await(5, TimeUnit.SECONDS));
                                            var request =
                                                    GraphEvolutionRequest.subgraph(
                                                                    "plan",
                                                                    document(),
                                                                    Values.empty())
                                                            .withAdmissionDeadline(
                                                                    Instant.now().plusMillis(750));
                                            context.requestGraphEvolution(
                                                    outcome
                                                            ? request.withFailurePolicy(
                                                                    GraphEvolutionRequest
                                                                            .FailurePolicy
                                                                            .RETURN_OUTCOME)
                                                            : request);
                                        });
        if (outcome)
            builder.node(
                    "after",
                    List.of("planner"),
                    () ->
                            context ->
                                    fail(
                                            "A hard admission deadline must not activate a successful successor"));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .compilerThreads(1)
                                .compilerQueueCapacity(16)
                                .compilerExecutor(compiler)
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            try {
                var handle =
                        engine.submit(MerakJob.of("admission.compiler.deadline", builder.build()));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(result.isFailed());
                assertEquals(
                        GraphEvolutionException.Reason.DEADLINE,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.DEADLINE),
                        handle.graphEvolutions(10, 65536).operations().get(0).reason());
                assertEquals(1, release.getCount());
                assertEquals(0, factories.get());
                assertEquals(1, handle.topologySnapshots().size());
                assertEquals(0, handle.topologySnapshots().get("/").revision());
            } finally {
                release.countDown();
            }
        } finally {
            release.countDown();
            compiler.shutdownNow();
            assertTrue(compiler.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(0, factories.get());
    }

    @Test
    void anAlreadyExpiredProposalIsRejectedBeforeCreatingAnyGeneratedTask() throws Exception {
        var factories = new AtomicInteger();
        var request =
                GraphEvolutionRequest.subgraph("expired", document(), Values.empty())
                        .withAdmissionDeadline(Instant.now().minusSeconds(1));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks(factories)),
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            var result = engine.submit(MerakJob.of("admission.expired", graph)).await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.DEADLINE,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, factories.get());
        }
    }

    @Test
    void admissionExpiryDoesNotCancelAGraphWhoseStructureWasAlreadyAccepted() throws Exception {
        var entered = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var factories = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                entered.countDown();
                                                return pending;
                                            };
                                });
        var expiry = Instant.now().plusMillis(1500);
        var request =
                GraphEvolutionRequest.subgraph("accepted", document(), Values.empty())
                        .withAdmissionDeadline(expiry);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks),
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            var handle = engine.submit(MerakJob.of("admission.accepted", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Thread.sleep(Math.max(1, Duration.between(Instant.now(), expiry).toMillis() + 30));
            assertFalse(handle.completion().toCompletableFuture().isDone());
            pending.complete(TaskOutcome.result(Values.of("answer", 42)));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, factories.get());
            assertEquals(
                    42,
                    GraphEvolutionResult.from(result.outputs().get("planner"))
                            .result()
                            .require("answer", Integer.class));
        } finally {
            pending.complete(TaskOutcome.result(Values.empty()));
        }
    }

    @Test
    void replayOfAnAcceptedReceiptDoesNotRequireFreshAdmissionAfterItsOriginalDeadline()
            throws Exception {
        var factories = new AtomicInteger();
        var expiry = Instant.now().plusMillis(1500);
        var request =
                GraphEvolutionRequest.subgraph("replay", document(), Values.empty())
                        .withAdmissionDeadline(expiry);
        var policy = policy(tasks(factories));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context -> {
                                            Thread.sleep(
                                                    Math.max(
                                                            1,
                                                            Duration.between(Instant.now(), expiry)
                                                                            .toMillis()
                                                                    + 30));
                                            context.requestGraphEvolution(request);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            var result = engine.submit(MerakJob.of("admission.replay", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, factories.get());
            assertEquals(
                    42,
                    GraphEvolutionResult.from(result.outputs().get("second"))
                            .result()
                            .require("answer", Integer.class));
        }
    }
}
