package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 停止持有入口屏障或已领取区域租约的控制节点，原保护原子交给替换计划。 */
public final class HeldControllerStopExample {
    private HeldControllerStopExample() {}

    public static int run(boolean claim) throws Exception {
        var original = new TaskReference("held.original", "1");
        var replacement = new TaskReference("held.new", "1");
        var entered = new CompletableFuture<Void>();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var model = new CompletableFuture<TaskOutcome>();
        var futureCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> context.setResult("answer", 42))
                        .registerVersion(
                                new TaskDescriptor(
                                        original,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    CompletionStage<?> prepared =
                                                            claim
                                                                    ? context.evolution()
                                                                            .prepareEvolution(
                                                                                    PrepareEvolutionRequest
                                                                                            .region(
                                                                                                    0,
                                                                                                    "owned"))
                                                                    : CompletableFuture
                                                                            .completedFuture(null);
                                                    return prepared.thenCompose(
                                                            receipt -> {
                                                                entered.complete(null);
                                                                return new CompletableFuture<
                                                                        TaskOutcome>();
                                                            });
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "example.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "target", List.of(), policy, tasks.bind(original, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return model;
                                                })
                        .node("future", List.of(), () -> context -> futureCalls.incrementAndGet())
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "owned",
                                        "target",
                                        Set.of("future"),
                                        Duration.ofSeconds(10)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("held.controller.stop", graph));
            entered.get(5, TimeUnit.SECONDS);
            var channel = access.get(5, TimeUnit.SECONDS);
            var before = channel.snapshot().toCompletableFuture().get(5, TimeUnit.SECONDS);
            var expiry =
                    claim
                            ? before.holds().values().iterator().next().expiresAt()
                            : before.barriers().get("owned").expiresAt();
            var prepared =
                    channel.prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            0, Set.of("target", "future"), Duration.ofSeconds(20)))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            var during = channel.snapshot().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (prepared.stopPhase() != PreparedEvolution.StopPhase.CONFIRMED
                    || prepared.expiresAt().isAfter(expiry)
                    || !during.barriers().isEmpty()
                    || !during.holds().keySet().equals(Set.of(prepared.leaseId()))
                    || futureCalls.get() != 0)
                throw new IllegalStateException("Original hold was not transferred safely");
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
                                                                    replacement.version())))))
                            .build();
            model.complete(
                    TaskOutcome.evolving(
                            Values.empty(),
                            Values.empty(),
                            GraphEvolutionRequest.patch("replace", prepared, patch)));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (!result.isSucceed())
                throw new IllegalStateException(
                        "Held controller replacement failed", result.cause());
            if (futureCalls.get() != 1
                    || !handle.topologySnapshots().get("/").holds().isEmpty()
                    || !handle.topologySnapshots().get("/").barriers().isEmpty())
                throw new IllegalStateException("Held controller leaked a region");
            return result.result().get("answer", Integer.class).get();
        }
    }
}
