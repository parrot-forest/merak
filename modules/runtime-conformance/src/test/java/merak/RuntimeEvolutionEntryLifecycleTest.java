package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 相同执行流水线的同步、异步和策略入口；控制只在生命周期成功后交给owner。 */
@Timeout(20)
class RuntimeEvolutionEntryLifecycleTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .queueCapacity(16)
                    .build();
    private static final TaskReference UNIT = new TaskReference("entry.lifecycle.unit", "1");

    private static final class Lifecycle {
        final String scenario;
        final GraphEvolutionRequest request;
        final List<String> calls = new CopyOnWriteArrayList<>();
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        final CompletableFuture<TaskOutcome> pending = new CompletableFuture<>();

        Lifecycle(String scenario, GraphEvolutionMode mode) {
            this.scenario = scenario;
            var document =
                    GraphDocument.of(
                            Values.copyOf(
                                    Map.of(
                                            "schemaVersion",
                                            1,
                                            "nodes",
                                            List.of(
                                                    Map.of(
                                                            "id",
                                                            "runtime.unit",
                                                            "tasks",
                                                            List.of(
                                                                    Map.of(
                                                                            "type",
                                                                            UNIT.type(),
                                                                            "version",
                                                                            UNIT.version(),
                                                                            "config",
                                                                            Map.of(
                                                                                    "answer",
                                                                                    42))))))));
            request =
                    new GraphEvolutionRequest(
                            "entry.plan",
                            mode,
                            0,
                            document,
                            Values.empty(),
                            null,
                            null,
                            merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                            null);
        }

        boolean pre() {
            calls.add("pre");
            if (scenario.equals("pre_failure")) throw new IllegalStateException("pre failed");
            return !scenario.equals("pre_false");
        }

        void sync(MerakTaskContext context) {
            calls.add("execute");
            if (!scenario.equals("post_control")) context.requestGraphEvolution(request);
            if (scenario.equals("execute_failure"))
                throw new IllegalStateException("execute failed");
            if (scenario.equals("cancelled")) {
                entered.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("cancelled source");
                }
            }
        }

        CompletionStage<TaskOutcome> async(AsyncTaskContext context) {
            calls.add("execute");
            if (scenario.equals("execute_failure"))
                return CompletableFuture.failedStage(new IllegalStateException("execute failed"));
            if (scenario.equals("cancelled")) {
                context.onCancellation(context::acknowledgeCancellation);
                entered.countDown();
                return pending;
            }
            return CompletableFuture.completedStage(
                    scenario.equals("post_control")
                            ? TaskOutcome.empty()
                            : TaskOutcome.evolving(Values.empty(), Values.empty(), request));
        }

        void post(MerakTaskContext context) {
            calls.add("post");
            assertTrue(
                    Thread.currentThread()
                            .getName()
                            .startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
            if (scenario.equals("post_failure")) throw new IllegalStateException("post failed");
            if (scenario.equals("post_control")) context.requestGraphEvolution(request);
        }

        Task task(String entry) {
            return switch (entry) {
                case "sync" ->
                        new Task() {
                            @Override
                            public boolean preExecute(MerakTaskContext context) {
                                return pre();
                            }

                            @Override
                            public void execute(MerakTaskContext context) {
                                sync(context);
                            }

                            @Override
                            public void postExecute(MerakTaskContext context) {
                                post(context);
                            }
                        };
                case "async" ->
                        new AsyncTask() {
                            @Override
                            public boolean preExecute(MerakTaskContext context) {
                                return pre();
                            }

                            @Override
                            public CompletionStage<TaskOutcome> executeAsync(
                                    AsyncTaskContext context) {
                                return async(context);
                            }

                            @Override
                            public void postExecute(MerakTaskContext context) {
                                post(context);
                            }
                        };
                case "strategy" ->
                        new MerakStrategyTask() {
                            @Override
                            public boolean preExecute(MerakTaskContext context) {
                                return pre();
                            }

                            @Override
                            public void execute(MerakTaskContext context) {
                                sync(context);
                            }

                            @Override
                            public void postExecute(MerakTaskContext context) {
                                post(context);
                            }
                        };
                default -> throw new IllegalArgumentException(entry);
            };
        }
    }

    private static Stream<Arguments> cases() {
        return Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                        GraphEvolutionMode.REWRITE_SELF)
                .flatMap(
                        mode ->
                                Stream.of("sync", "async", "strategy")
                                        .flatMap(
                                                entry ->
                                                        Stream.of(
                                                                        "normal",
                                                                        "middle",
                                                                        "execute_failure",
                                                                        "post_failure",
                                                                        "pre_false",
                                                                        "pre_failure",
                                                                        "post_control",
                                                                        "cancelled")
                                                                .map(
                                                                        scenario ->
                                                                                Arguments.of(
                                                                                        mode, entry,
                                                                                        scenario))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void entryLifecyclePublishesOnlyTheSuccessfulFinalControlAndRejectsLatePlans(
            GraphEvolutionMode mode, String entry, String scenario) throws Exception {
        var lifecycle = new Lifecycle(scenario, mode);
        var generated = new AtomicInteger();
        var secondFactory = new AtomicInteger();
        var successors = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration -> {
                                    generated.incrementAndGet();
                                    lifecycle.calls.add("generated");
                                    return context ->
                                            context.setResult(
                                                    "answer",
                                                    configuration.require("answer", Integer.class));
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var builder = ActorAgentGraph.builder();
        Supplier<Task> source = () -> lifecycle.task(entry);
        if (scenario.equals("middle"))
            builder.evolvingNode(
                    "source",
                    List.of(),
                    policy,
                    source,
                    () -> {
                        secondFactory.incrementAndGet();
                        return context -> {};
                    });
        else builder.evolvingNode("source", List.of(), policy, source);
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "after",
                    List.of("source"),
                    () ->
                            context -> {
                                successors.incrementAndGet();
                                context.setResult(
                                        "answer",
                                        scenario.equals("pre_false")
                                                ? 0
                                                : GraphEvolutionResult.from(context.input("source"))
                                                        .result()
                                                        .require("answer", Integer.class));
                            });
        try (var engine = MerakEngine.createAndStart(CONFIG)) {
            var handle =
                    engine.submit(
                            MerakJob.of("entry.lifecycle", builder.build())
                                    .withTimeout(Duration.ofSeconds(10)));
            if (scenario.equals("cancelled")) {
                assertTrue(lifecycle.entered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .status());
                lifecycle.release.countDown();
                lifecycle.pending.complete(
                        TaskOutcome.evolving(Values.empty(), Values.empty(), lifecycle.request));
            } else {
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                boolean accepted = scenario.equals("normal") || scenario.equals("post_control");
                assertEquals(
                        accepted || scenario.equals("pre_false"),
                        result.isSucceed(),
                        () -> String.valueOf(result.cause()));
                assertEquals(accepted ? 1 : 0, generated.get());
                assertEquals(
                        mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH
                                        && (accepted || scenario.equals("pre_false"))
                                ? 1
                                : 0,
                        successors.get());
                assertEquals(
                        List.of("pre"), lifecycle.calls.stream().filter("pre"::equals).toList());
                assertEquals(
                        scenario.equals("pre_failure") ? 0 : 1,
                        lifecycle.calls.stream().filter("post"::equals).count());
                assertEquals(
                        scenario.startsWith("pre_") ? 0 : 1,
                        lifecycle.calls.stream().filter("execute"::equals).count());
                if (accepted) {
                    assertTrue(
                            lifecycle.calls.indexOf("post") < lifecycle.calls.indexOf("generated"));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                } else if (scenario.equals("middle"))
                    assertEquals(
                            GraphEvolutionException.Reason.INVALID_BOUNDARY,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
            }
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.activeJobCount() != 0
                                || engine.resourceStatistics().reservedNodeCells() != 0
                                || engine.resourceStatistics().admittedNodes() != 0
                                || engine.queuedCompilationCount() != 0
                                || engine.runningCompilationCount() != 0
                                || engine.asyncOperationStatistics().inFlight() != 0)
                            Thread.sleep(1);
                    });
            if (!Set.of("normal", "post_control").contains(scenario)) {
                assertEquals(0, generated.get());
                assertTrue(handle.graphEvolutionUsage().isEmpty());
            }
            assertEquals(0, secondFactory.get());
        } finally {
            lifecycle.release.countDown();
            lifecycle.pending.complete(TaskOutcome.empty());
        }
    }
}
