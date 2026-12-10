package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeEvolutionNestedAdmissionTest {
    static Stream<Arguments> cases() {
        return Stream.of(GraphEvolutionMode.EXECUTE_SUBGRAPH, GraphEvolutionMode.REWRITE_SELF)
                .flatMap(
                        mode ->
                                Stream.of("depth", "nodes")
                                        .map(boundary -> Arguments.of(mode, boundary)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void nestedDepthAndCumulativeNodesCannotBeSwallowedByEitherReturnOutcome(
            GraphEvolutionMode mode, String boundary) throws Exception {
        var planners = new AtomicInteger();
        var leaves = new AtomicInteger();
        var plan = new TaskReference("nested.planner", "1");
        var leaf = new TaskReference("nested.leaf", "1");
        var innerDocument =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "leaf",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        leaf.type(),
                                                                        "version",
                                                                        leaf.version())))))));
        var inner =
                GraphEvolutionRequest.subgraph("inner", innerDocument, Values.empty())
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plan,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            planners.incrementAndGet();
                                            context.requestGraphEvolution(inner);
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    leaves.incrementAndGet();
                                    return context -> fail("Rejected leaf executed");
                                });
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxDepth(boundary.equals("depth") ? 1 : 8)
                        .maxNodesPerProposal(1)
                        .maxTotalNodes(boundary.equals("nodes") ? 1 : 8)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(plan)
                        .allowTask(leaf)
                        .modes(EnumSet.of(mode, GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .limits(limits)
                        .build();
        var outerDocument =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "nested",
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        plan.type(),
                                                                        "version",
                                                                        plan.version())))))));
        var outer =
                new GraphEvolutionRequest(
                                "outer",
                                mode,
                                0,
                                outerDocument,
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null)
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(outer))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("nested.admission", graph));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.LIMIT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(1, planners.get());
            assertEquals(0, leaves.get());
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(2, usage.proposedOperations());
            assertEquals(1, usage.appliedOperations());
            assertEquals(1, usage.generatedNodes());
            assertEquals(2, handle.graphEvolutions(10, 65536).operations().size());
            assertTrue(
                    handle.graphEvolutions(10, 65536).operations().stream()
                            .allMatch(
                                    operation ->
                                            operation
                                                    .reason()
                                                    .equals(
                                                            Optional.of(
                                                                    GraphEvolutionException.Reason
                                                                            .LIMIT))));
        }
    }
}
