package example;

import merak.*;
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

@Timeout(25)
class EvolutionFailureConsumerTest {
    static Stream<Arguments> cases() {
        return Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.REWRITE_SELF,
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                .flatMap(
                        mode ->
                                Stream.of("budget", "permission", "output", "ordinary")
                                        .map(kind -> Arguments.of(mode, kind)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void actualJarPreservesHardFailuresAndExplicitOrdinaryOutcomes(
            GraphEvolutionMode mode, String kind) throws Exception {
        assertTrue(
                GraphEvolutionRequest.class
                        .getResource("GraphEvolutionRequest.class")
                        .toString()
                        .startsWith("jar:"));
        var calls = new AtomicInteger();
        var after = new AtomicInteger();
        var unit = new TaskReference("public.unit", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        unit,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            if (kind.equals("ordinary"))
                                                throw new IllegalStateException("ordinary failure");
                                            if (kind.equals("output"))
                                                context.setOutput("large", "x".repeat(4096));
                                        });
        var builder =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(unit)
                        .modes(Set.of(mode))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(kind.equals("budget") ? 1 : 2048)
                                        .build());
        if (kind.equals("permission"))
            builder.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("public.permission", "1"),
                            Duration.ofSeconds(5),
                            Optional.empty(),
                            request -> false));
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
                                                        "generated",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        unit.type(),
                                                                        "version",
                                                                        unit.version())))))));
        var request =
                new GraphEvolutionRequest(
                                "public.plan",
                                mode,
                                0,
                                document,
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
                                builder.build(),
                                () -> context -> context.requestGraphEvolution(request));
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            graph.node("after", List.of("planner"), () -> context -> after.incrementAndGet());
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("public.failure", graph.build()));
            var result = handle.await();
            if (kind.equals("ordinary")) {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                assertEquals(GraphEvolutionResult.Status.EXECUTION_FAILED, receipt.status());
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.EXECUTION_FAILED),
                        receipt.failureReason());
                assertEquals(0, receipt.outputs().size());
                assertEquals(0, receipt.result().size());
            } else {
                assertTrue(result.isFailed());
                assertEquals(
                        kind.equals("permission")
                                ? GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY
                                : GraphEvolutionException.Reason.LIMIT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
                assertEquals(0, after.get());
            }
            assertEquals(kind.equals("ordinary") || kind.equals("output") ? 1 : 0, calls.get());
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
