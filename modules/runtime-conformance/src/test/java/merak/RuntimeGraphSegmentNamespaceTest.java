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
class RuntimeGraphSegmentNamespaceTest {
    private static final TaskReference STEP = new TaskReference("segment.namespace", "1");

    private static Map<String, Object> node(String id, List<String> dependencies, String action) {
        return Map.of(
                "id",
                id,
                "dependsOn",
                dependencies,
                "inheritEvolution",
                true,
                "tasks",
                List.of(
                        Map.of(
                                "type",
                                STEP.type(),
                                "version",
                                STEP.version(),
                                "config",
                                Map.of("action", action))));
    }

    private static GraphDocument document(List<Map<String, Object>> nodes) {
        return GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes)));
    }

    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        first ->
                                Stream.of(false, true)
                                        .map(overlap -> Arguments.of(first, overlap)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void finalSegmentExportsAreIndependentOfPriorNodeNamesAndDeclarationOrder(
            boolean sourceFirst, boolean overlap) throws Exception {
        var calls = new AtomicInteger();
        var tasks = new TaskRegistry();
        var last = document(List.of(node("leaf", List.of(), "last")));
        tasks.registerVersion(
                new TaskDescriptor(
                        STEP,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                configuration ->
                        context -> {
                            calls.incrementAndGet();
                            switch (configuration.require("action", String.class)) {
                                case "prior" -> {
                                    context.setOutput("value", 7);
                                    context.setResult("answer", 7);
                                }
                                case "last" -> {
                                    context.setOutput("value", 42);
                                    context.setResult("answer", 42);
                                }
                                case "next" ->
                                        context.requestGraphEvolution(
                                                GraphEvolutionRequest.continueWith(
                                                        "next", last, Values.empty()));
                                default -> throw new AssertionError(configuration);
                            }
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(STEP)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .allowNestedEvolution(true)
                        .build();
        String priorId = overlap ? "leaf" : "prior";
        var prior = node(priorId, List.of(), "prior");
        var next = node("resume", List.of(priorId), "next");
        var first = document(sourceFirst ? List.of(next, prior) : List.of(prior, next));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.continueWith(
                                                                "first", first, Values.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("segment.namespace", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(Set.of("leaf"), receipt.outputs().asMap().keySet());
            assertEquals(
                    42,
                    merak.internal.ExpansionValues.fromDocument(
                                    receipt.outputs().get("leaf").orElseThrow())
                            .require("value", Integer.class));
            assertEquals(Values.of("answer", 42), receipt.result());
            assertEquals(3, calls.get());
            assertEquals(4, handle.nodeSnapshots().size());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(snapshot -> snapshot.state() == NodeState.SUCCEEDED));
            if (overlap)
                assertEquals(
                        2,
                        handle.nodeSnapshots().values().stream()
                                .filter(snapshot -> snapshot.identity().nodeId().equals("leaf"))
                                .map(snapshot -> snapshot.identity().path())
                                .distinct()
                                .count());
        }
    }
}
