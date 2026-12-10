package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Replace an event wait, retry wait or child wait after the original owner confirms termination. */
public final class ControlStopExample {
    private ControlStopExample() {}

    public static int run(String mode) throws Exception {
        if (!Set.of("event", "retry", "child").contains(mode))
            throw new IllegalArgumentException("Unknown control mode");
        var original = new TaskReference("control.original", "1");
        var replacement = new TaskReference("control.new", "1");
        var sdk = new TaskReference("control.sdk", "1");
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var model = new CompletableFuture<TaskOutcome>();
        var entered = new CompletableFuture<Void>();
        var cancelled = new AtomicInteger();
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
                                        sdk,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            () -> {
                                                                cancelled.incrementAndGet();
                                                                context.acknowledgeCancellation();
                                                            });
                                                    entered.complete(null);
                                                    return new CompletableFuture<>();
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        original,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context)
                                                    throws Exception {
                                                if (mode.equals("event"))
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "approval",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(20),
                                                                    1024));
                                                else if (mode.equals("retry"))
                                                    throw new RetryableTaskException("retry later");
                                                else
                                                    context.requestFanOut(
                                                            new FanOutRequest(
                                                                    "children",
                                                                    List.of(
                                                                            new FanOutItem(
                                                                                    "one",
                                                                                    Values
                                                                                            .empty()))));
                                            }
                                        });
        var builder = ActorAgentGraph.builder();
        if (mode.equals("child")) {
            var leaf =
                    ActorAgentGraph.builder()
                            .node("leaf", List.of(), tasks.bind(sdk, Values.empty()))
                            .build();
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "children",
                            leaf,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    tasks.bind(original, Values.empty()));
        } else if (mode.equals("retry")) {
            var retry =
                    new RetryPolicy(
                            3,
                            Duration.ofSeconds(2),
                            Duration.ofSeconds(2),
                            1,
                            0,
                            Duration.ofSeconds(20),
                            Set.of(RetryPolicy.FailureKind.TRANSIENT));
            builder.policyNode(
                    "target",
                    List.of(),
                    new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null),
                    tasks.bind(original, Values.empty()));
        } else builder.node("target", List.of(), tasks.bind(original, Values.empty()));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "example.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                builder.evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return model;
                                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("control.stop." + mode, graph));
            var channel = access.get(5, TimeUnit.SECONDS);
            var expected =
                    mode.equals("event")
                            ? NodeState.WAITING_EVENT
                            : mode.equals("retry") ? NodeState.RETRY_WAIT : NodeState.CHILD_WAIT;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.nodeSnapshots().get("target").state() != expected) {
                if (System.nanoTime() >= until)
                    throw new IllegalStateException("Original node did not reach its control wait");
                Thread.sleep(1);
            }
            if (mode.equals("child")) entered.get(5, TimeUnit.SECONDS);
            var snapshot = channel.snapshot().toCompletableFuture().get(5, TimeUnit.SECONDS);
            var prepared =
                    channel.prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            snapshot.revision(),
                                            Set.of("target"),
                                            Duration.ofSeconds(10)))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            if (prepared.stopPhase() != PreparedEvolution.StopPhase.CONFIRMED)
                throw new IllegalStateException("Control stop was not confirmed");
            if (mode.equals("event") && engine.resourceStatistics().activeEventWaits() != 0
                    || mode.equals("child") && cancelled.get() != 1)
                throw new IllegalStateException("Original control was not terminated");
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
                throw new IllegalStateException("Control replacement failed", result.cause());
            var topology = handle.topologySnapshots().get("/");
            var retired = topology.retired().values().iterator().next().node();
            if (topology.revision() != 1
                    || retired.state() != NodeState.CANCELLED
                    || retired.latestAttempt().orElseThrow().state()
                            != (mode.equals("retry")
                                    ? AttemptState.FAILED
                                    : AttemptState.CANCELLED))
                throw new IllegalStateException("Original attempt history was lost");
            return result.result().get("answer", Integer.class).get();
        }
    }
}
