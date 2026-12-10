package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeTopologyLiveMessageTest {
    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static void waiting(JobHandle handle, String id) {
        var completion = handle.completion().toCompletableFuture();
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()
                            && handle.nodeSnapshots().get(id).state() != NodeState.ASYNC_WAIT)
                        Thread.sleep(1);
                });
        assertFalse(completion.isDone());
        assertEquals(NodeState.ASYNC_WAIT, handle.nodeSnapshots().get(id).state());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void
            realRetiredAsyncSuccessOrFailureAndMetadataCannotAffectALiveReplacementOrAnUnrelatedOldAttempt(
                    boolean lateFailure) throws Exception {
        var original = new CompletableFuture<AsyncTaskContext>();
        var current = new CompletableFuture<AsyncTaskContext>();
        var other = new CompletableFuture<AsyncTaskContext>();
        var oldStage = new CompletableFuture<TaskOutcome>();
        var newStage = new CompletableFuture<TaskOutcome>();
        var otherStage = new CompletableFuture<TaskOutcome>();
        var readyToStop = new CompletableFuture<Void>();
        var cancelled = new CountDownLatch(1);
        var replacements = new AtomicInteger();
        var oldRef = new TaskReference("topology.live.old", "1");
        var newRef = new TaskReference("topology.live.new", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        oldRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(cancelled::countDown);
                                                    original.complete(context);
                                                    return oldStage;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        newRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    replacements.incrementAndGet();
                                                    current.complete(context);
                                                    return newStage;
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(newRef)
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
                                                                newRef.type(),
                                                                "version",
                                                                newRef.version())))))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(oldRef, Values.empty()))
                        .node(
                                "other",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    other.complete(context);
                                                    return otherStage;
                                                })
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        readyToStop
                                                                .thenCompose(
                                                                        ignored ->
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
                                                                                                                                15))))
                                                                .thenApply(
                                                                        receipt ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "replace",
                                                                                                                receipt,
                                                                                                                patch))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(3)
                                .maxMaterializedNodes(4)
                                .build())) {
            var handle = engine.submit(MerakJob.of("topology.live", graph));
            var old = await(original);
            var unrelated = await(other);
            waiting(handle, "target");
            waiting(handle, "other");
            readyToStop.complete(null);
            assertTrue(
                    cancelled.await(8, TimeUnit.SECONDS),
                    () ->
                            "Stop did not reach the active SDK: "
                                    + handle.nodeSnapshots()
                                    + "; result="
                                    + handle.completion().toCompletableFuture().getNow(null));
            var before = handle.topologySnapshots().get("/");
            assertEquals(0, before.revision());
            assertTrue(old.acknowledgeCancellation());
            var replacement = await(current);
            waiting(handle, "target");
            waiting(handle, "other");
            var live = handle.topologySnapshots().get("/");
            var instance = live.active().get("target");
            assertEquals(1, live.revision());
            assertEquals(1, instance.node().identity().generation());
            assertNotEquals(before.active().get("target").instanceId(), instance.instanceId());
            assertEquals(
                    unrelated.attemptIdentity(),
                    live.active().get("other").node().latestAttempt().orElseThrow().identity());
            assertFalse(
                    old.events()
                            .emit(
                                    new TaskEvent(
                                            "host", "retired_metadata", Values.of("bad", true))));
            var closed =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            old.state()
                                                    .compareAndSet(
                                                            "retired.metadata",
                                                            0,
                                                            Values.of("bad", true))));
            assertEquals(
                    TaskStateException.Reason.CLOSED,
                    assertInstanceOf(TaskStateException.class, closed.getCause()).reason());
            if (lateFailure)
                oldStage.completeExceptionally(
                        new IllegalStateException("private_retired_failure"));
            else oldStage.complete(TaskOutcome.result(Values.of("answer", -1)));
            assertTrue(
                    await(
                                    replacement
                                            .state()
                                            .compareAndSet(
                                                    "current.metadata", 0, Values.of("value", 42)))
                            .applied());
            assertEquals(live, handle.topologySnapshots().get("/"));
            assertFalse(handle.completion().toCompletableFuture().isDone());
            assertTrue(otherStage.complete(TaskOutcome.result(Values.of("answer", 7))));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(8),
                    () -> {
                        while (handle.nodeSnapshots().get("other").state() != NodeState.SUCCEEDED)
                            Thread.sleep(1);
                    });
            assertEquals(NodeState.ASYNC_WAIT, handle.nodeSnapshots().get("target").state());
            assertFalse(handle.completion().toCompletableFuture().isDone());
            newStage.complete(TaskOutcome.result(Values.of("answer", 42)));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, replacements.get());
            assertEquals(live.retired(), handle.topologySnapshots().get("/").retired());
            assertFalse(handle.taskStateSnapshots().containsKey("retired.metadata"));
            assertEquals(
                    Values.of("value", 42),
                    handle.taskStateSnapshots().get("current.metadata").data());
            assertTrue(
                    handle.events().events().stream()
                            .noneMatch(
                                    event ->
                                            event.taskEvent()
                                                    .filter(
                                                            value ->
                                                                    value.type()
                                                                            .equals(
                                                                                    "retired_metadata"))
                                                    .isPresent()));
        } finally {
            oldStage.complete(TaskOutcome.empty());
            newStage.complete(TaskOutcome.empty());
            otherStage.complete(TaskOutcome.empty());
        }
    }
}
