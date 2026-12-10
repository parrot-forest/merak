package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimePatchBudgetBoundaryTest {
    private static final TaskReference LEAF = new TaskReference("patch.budget.leaf", "1");

    private static Stream<Arguments> cases() {
        return Stream.of("nodes", "edges", "bytes", "operations", "instances", "attempts")
                .flatMap(
                        kind ->
                                Stream.of(false, true)
                                        .flatMap(
                                                exact ->
                                                        Stream.of(false, true)
                                                                .flatMap(
                                                                        async ->
                                                                                Arrays.stream(
                                                                                                GraphEvolutionRequest
                                                                                                        .FailurePolicy
                                                                                                        .values())
                                                                                        .map(
                                                                                                policy ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        kind,
                                                                                                                        exact,
                                                                                                                        async,
                                                                                                                        policy)))));
    }

    private static Values leaf(int value) {
        return Values.copyOf(
                Map.of(
                        "id",
                        "future",
                        "dependsOn",
                        List.of("finish"),
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        LEAF.type(),
                                        "version",
                                        LEAF.version(),
                                        "config",
                                        Map.of("value", value, "payload", "x".repeat(2048))))));
    }

    private static Supplier<Task> planner(
            boolean async, GraphEvolutionRequest request, AtomicInteger calls) {
        return async
                ? () ->
                        (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            TaskOutcome.evolving(
                                                    Values.empty(), Values.empty(), request));
                                }
                : () ->
                        context -> {
                            calls.incrementAndGet();
                            context.requestGraphEvolution(request);
                        };
    }

    @ParameterizedTest
    @MethodSource("cases")
    void deletionDoesNotRefundAnyCumulativeBudgetAndOneExtraUnitIsRejectedBeforeNewWork(
            String kind,
            boolean exact,
            boolean async,
            GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var factories = new AtomicInteger();
        var leafCalls = new AtomicInteger();
        var planners = new AtomicInteger();
        var finish = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        LEAF,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    factories.incrementAndGet();
                                    return context -> {
                                        leafCalls.incrementAndGet();
                                        context.setResult(
                                                "answer", config.require("value", Integer.class));
                                    };
                                });
        var requests =
                List.of(
                        GraphEvolutionRequest.patch(
                                        "first",
                                        0,
                                        GraphPatch.builder().replaceNode(leaf(11)).build())
                                .withFailurePolicy(failurePolicy),
                        GraphEvolutionRequest.patch(
                                        "second",
                                        1,
                                        GraphPatch.builder().removeNode("future").build())
                                .withFailurePolicy(failurePolicy),
                        GraphEvolutionRequest.patch(
                                        "third", 2, GraphPatch.builder().addNode(leaf(42)).build())
                                .withFailurePolicy(failurePolicy));
        int totalBytes = requests.stream().mapToInt(GraphEvolutionRequest::documentBytes).sum();
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxNodesPerProposal(1)
                        .maxTotalNodes(kind.equals("nodes") && !exact ? 2 : 3)
                        .maxEdgesPerProposal(1)
                        .maxTotalEdges(kind.equals("edges") && !exact ? 1 : 2)
                        .maxDocumentBytes(
                                requests.stream()
                                        .mapToInt(GraphEvolutionRequest::documentBytes)
                                        .max()
                                        .orElseThrow())
                        .maxTotalDocumentBytes(
                                kind.equals("bytes") && !exact ? totalBytes - 1 : totalBytes)
                        .maxOperationsPerRun(kind.equals("operations") && !exact ? 2 : 3)
                        .maxValidationAttempts(3)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.budget")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .limits(limits)
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                planner(async, requests.get(0), planners))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                planner(async, requests.get(1), planners))
                        .evolvingNode(
                                "third",
                                List.of("second"),
                                policy,
                                planner(async, requests.get(2), planners))
                        .node("finish", List.of("third"), () -> context -> finish.incrementAndGet())
                        .node(
                                "future",
                                List.of("finish"),
                                () -> {
                                    fail("Original factory executed");
                                    return context -> {};
                                })
                        .build();
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .maxMaterializedNodes(1)
                        .maxNodesPerRun(kind.equals("instances") && !exact ? 6 : 7)
                        .maxAttemptsPerRun(kind.equals("attempts") && !exact ? 4 : 5)
                        .build();
        try (var engine = MerakEngine.createAndStart(config)) {
            var handle = engine.submit(MerakJob.of("patch.budget", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(exact, result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(3, planners.get());
            assertEquals(exact ? 1 : 0, factories.get());
            assertEquals(factories.get(), leafCalls.get());
            boolean installed = exact || kind.equals("attempts");
            int revision = installed ? 3 : 2;
            var topology = handle.topologySnapshots().get("/");
            assertEquals(revision, topology.revision());
            assertEquals(2, topology.retired().size());
            assertEquals(
                    Set.of(0L, 1L),
                    topology.retired().values().stream()
                            .map(instance -> instance.node().identity().generation())
                            .collect(java.util.stream.Collectors.toSet()));
            topology.retired()
                    .values()
                    .forEach(instance -> assertEquals(NodeState.PENDING, instance.node().state()));
            assertEquals(installed, topology.active().containsKey("future"));
            if (installed)
                assertEquals(2, topology.active().get("future").node().identity().generation());
            assertEquals(installed ? 1 : 0, finish.get());
            if (exact) assertEquals(42, result.result().get("answer", Integer.class).get());
            else if (kind.equals("attempts") || kind.equals("instances"))
                assertInstanceOf(RejectedExecutionException.class, result.cause());
            else
                assertEquals(
                        GraphEvolutionException.Reason.LIMIT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(revision, usage.appliedOperations());
            assertEquals(revision, usage.generatedNodes());
            assertEquals(installed ? 2 : 1, usage.generatedEdges());
            assertEquals(installed ? 7 : 6, usage.admittedNodes());
            assertEquals(exact ? 5 : kind.equals("attempts") ? 4 : 3, usage.attemptRecords());
            boolean proposalRejected =
                    !exact && (kind.equals("bytes") || kind.equals("operations"));
            assertEquals(proposalRejected ? 2 : 3, usage.proposedOperations());
            assertEquals(usage.proposedOperations(), usage.validationAttempts());
            assertEquals(
                    proposalRejected ? totalBytes - requests.get(2).documentBytes() : totalBytes,
                    usage.documentBytes());
            assertEquals(0, usage.reservedCandidateNodes());
            var operations = handle.graphEvolutions(8, 65536).operations();
            assertEquals(
                    revision, operations.stream().filter(GraphEvolutionSnapshot::accepted).count());
            for (var operation : operations)
                if (!operation.accepted())
                    assertEquals(
                            Optional.of(GraphEvolutionException.Reason.LIMIT), operation.reason());
            assertEquals(5, graph.nodes().size());
            assertEquals(Set.of("finish"), graph.nodes().get("future").dependencies());
            assertTimeoutPreemptively(
                    java.time.Duration.ofSeconds(5),
                    () -> {
                        while (engine.activeJobCount() != 0
                                || engine.resourceStatistics().admittedNodes() != 0
                                || engine.resourceStatistics().reservedNodeCells() != 0
                                || engine.runningCompilationCount() != 0) Thread.sleep(1);
                    });
        }
    }
}
