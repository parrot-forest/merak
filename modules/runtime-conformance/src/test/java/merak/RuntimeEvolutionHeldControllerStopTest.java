package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionHeldControllerStopTest {
    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(7, TimeUnit.SECONDS);
    }

    private static final TaskReference OLD = new TaskReference("controller", "1"),
            NEW = new TaskReference("replacement", "1");

    private static GraphPatch patch() {
        return GraphPatch.builder()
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
                                                        NEW.type(),
                                                        "version",
                                                        NEW.version())))))
                .build();
    }

    @ParameterizedTest
    @CsvSource({
        "barrier,true",
        "claimed,true",
        "approval,true",
        "demand,true",
        "barrier,false",
        "claimed,false",
        "approval,false",
        "demand,false"
    })
    void stoppingAControllerClosesItsPreviousHoldsAndKeepsTransferredMembersProtected(
            String kind, boolean transfer) throws Exception {
        var ready = new CompletableFuture<GraphEvolutionAccess>();
        var planner = new CompletableFuture<GraphEvolutionAccess>();
        var outcome = new CompletableFuture<TaskOutcome>();
        var oldPending = new CompletableFuture<TaskOutcome>();
        var futureCalls = new AtomicInteger();
        var replacementCalls = new AtomicInteger();
        var expiry = new AtomicReference<java.time.Instant>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            replacementCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var capability =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(NEW)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        tasks.registerVersion(
                new TaskDescriptor(
                        OLD,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        (AsyncTask)
                                context -> {
                                    context.onCancellation(context::acknowledgeCancellation);
                                    CompletionStage<PreparedEvolution> hold =
                                            kind.equals("barrier")
                                                    ? CompletableFuture.completedFuture(null)
                                                    : context.evolution()
                                                            .prepareEvolution(
                                                                    kind.equals("demand")
                                                                            ? new PrepareEvolutionRequest(
                                                                                    0,
                                                                                    Set.of(
                                                                                            "future"),
                                                                                    Duration
                                                                                            .ofSeconds(
                                                                                                    5),
                                                                                    null,
                                                                                    false)
                                                                            : PrepareEvolutionRequest
                                                                                    .region(
                                                                                            0,
                                                                                            "owned"));
                                    return hold.thenCompose(
                                            prepared -> {
                                                if (prepared != null)
                                                    expiry.set(prepared.expiresAt());
                                                ready.complete(context.evolution());
                                                return kind.equals("approval")
                                                        ? CompletableFuture.completedFuture(
                                                                TaskOutcome.waiting(
                                                                        Values.empty(),
                                                                        Values.empty(),
                                                                        new WaitRequest(
                                                                                "approval",
                                                                                Values.empty(),
                                                                                ConfigurationSchema
                                                                                        .anyObject(),
                                                                                Duration.ofSeconds(
                                                                                        20),
                                                                                1024)))
                                                        : oldPending;
                                            });
                                });
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "target", List.of(), capability, tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                capability,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    planner.complete(context.evolution());
                                                    return outcome;
                                                })
                        .node(
                                "future",
                                kind.equals("demand") ? List.of("target") : List.of(),
                                () -> context -> futureCalls.incrementAndGet());
        if (!kind.equals("demand"))
            builder.evolutionRegion(
                    new EvolutionRegion(
                            "owned", "target", Set.of("future"), Duration.ofSeconds(5)));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            var handle = engine.submit(MerakJob.of("stop.held.controller", builder.build()));
            await(ready);
            var access = await(planner);
            if (kind.equals("approval")) {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (handle.nodeSnapshots().get("target").state() != NodeState.WAITING_EVENT) {
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
            }
            var before = await(access.snapshot());
            if (kind.equals("barrier")) expiry.set(before.barriers().get("owned").expiresAt());
            assertEquals(0, futureCalls.get());
            var prepared =
                    await(
                            access.prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            0,
                                            transfer
                                                    ? Set.of("target", "future")
                                                    : Set.of("target"),
                                            Duration.ofSeconds(10))));
            assertEquals(PreparedEvolution.StopPhase.CONFIRMED, prepared.stopPhase());
            if (transfer) assertFalse(prepared.expiresAt().isAfter(expiry.get()));
            var held = await(access.snapshot());
            assertEquals(Set.of(prepared.leaseId()), held.holds().keySet());
            assertTrue(held.barriers().isEmpty());
            assertEquals(0, replacementCalls.get());
            if (transfer || kind.equals("demand")) assertEquals(0, futureCalls.get());
            else {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (futureCalls.get() == 0) {
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
            }
            assertEquals(0, engine.resourceStatistics().activeEventWaits());
            outcome.complete(
                    TaskOutcome.evolving(
                            Values.empty(),
                            Values.empty(),
                            GraphEvolutionRequest.patch("replace", prepared, patch())));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, futureCalls.get());
            assertEquals(1, replacementCalls.get());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            assertTrue(handle.topologySnapshots().get("/").barriers().isEmpty());
            oldPending.complete(TaskOutcome.result(Values.of("late", true)));
        }
    }
}
