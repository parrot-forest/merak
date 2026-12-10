package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeEvolutionPreAdmissionOutcomeTest {
    static Stream<Arguments> cases() {
        return Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.REWRITE_SELF,
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                .flatMap(
                        mode ->
                                Stream.of("output", "schema")
                                        .map(kind -> Arguments.of(mode, kind)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void repairablePreAdmissionRejectionStillEnforcesFinalOutputContract(
            GraphEvolutionMode mode, String kind) throws Exception {
        var calls = new AtomicInteger();
        var after = new AtomicInteger();
        var unit = new TaskReference("pre.admission", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        unit,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> calls.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(unit)
                        .modes(Set.of(mode))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(2048)
                                        .build())
                        .build();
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
                                                        "child",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        unit.type(),
                                                                        "version",
                                                                        unit.version())))))));
        var request =
                new GraphEvolutionRequest(
                                "invalid.boundary",
                                mode,
                                1,
                                document,
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null)
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var bindings =
                kind.equals("schema")
                        ? NodeBindings.builder()
                                .outputSchema(
                                        ConfigurationSchema.of("{\"required\":[\"missing\"]}"))
                                .build()
                        : NodeBindings.none();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                bindings,
                                NodeExecutionPolicy.defaults(),
                                policy,
                                () ->
                                        context -> {
                                            if (kind.equals("output"))
                                                context.setOutput("large", "x".repeat(4096));
                                            context.requestGraphEvolution(request);
                                        })
                        .node("after", List.of("planner"), () -> context -> after.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("pre.admission.output", graph));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(
                    kind.equals("output")
                            ? GraphEvolutionException.Reason.LIMIT
                            : GraphEvolutionException.Reason.INPUT_CONTRACT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
            assertEquals(0, calls.get());
            assertEquals(0, after.get());
            assertTrue(handle.graphEvolutions(10, 65536).operations().isEmpty());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.resourceStatistics().admittedNodes() != 0
                                || engine.resourceStatistics().retainedAttemptRecords() != 0)
                            Thread.sleep(1);
                    });
        }
    }
}
