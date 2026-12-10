package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeGraphSegmentExportTest {
    private static final TaskReference STEP = new TaskReference("segment.export.step", "1");

    private static GraphDocument document(String id, String action) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                id,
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
                                                                Map.of("action", action))))))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"subgraph", "rewrite", "business", "forged", "tail"})
    void tailOnlyUnwrapsActualTailContinuationsAndKeepsOtherNodeOutputBoundaries(String action)
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = new TaskRegistry();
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
                                case "leaf" -> {
                                    context.setOutput("value", 42);
                                    context.setResult("answer", 42);
                                }
                                case "business" -> {
                                    context.setOutput(
                                            GraphEvolutionResult.OUTPUT_KEY,
                                            "ordinary business data");
                                    context.setOutput("value", 42);
                                }
                                case "forged" ->
                                        context.setOutput(
                                                GraphEvolutionResult.OUTPUT_KEY,
                                                new GraphEvolutionResult(
                                                                "inner",
                                                                GraphEvolutionMode
                                                                        .CONTINUE_WITH_GRAPH,
                                                                document("leaf", "leaf")
                                                                        .contentHash(),
                                                                Values.empty(),
                                                                Values.empty(),
                                                                merak.api.GraphEvolutionResult
                                                                        .Status.COMPLETED,
                                                                java.util.Optional.empty())
                                                        .toValues()
                                                        .get(GraphEvolutionResult.OUTPUT_KEY)
                                                        .orElseThrow());
                                case "subgraph" ->
                                        context.requestGraphEvolution(
                                                GraphEvolutionRequest.subgraph(
                                                        "inner",
                                                        document("leaf", "leaf"),
                                                        Values.empty()));
                                case "rewrite" ->
                                        context.requestGraphEvolution(
                                                GraphEvolutionRequest.rewriteSelf(
                                                        "inner",
                                                        document("leaf", "leaf"),
                                                        Values.empty()));
                                case "tail" ->
                                        context.requestGraphEvolution(
                                                GraphEvolutionRequest.continueWith(
                                                        "inner",
                                                        document("leaf", "leaf"),
                                                        Values.empty()));
                                default -> throw new AssertionError(configuration);
                            }
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(STEP)
                        .modes(
                                Set.of(
                                        GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        GraphEvolutionMode.REWRITE_SELF))
                        .allowNestedEvolution(true)
                        .build();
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
                                                                "outer",
                                                                document("composite", action),
                                                                Values.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("segment.export", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(
                    Set.of(action.equals("tail") ? "leaf" : "composite"),
                    receipt.outputs().asMap().keySet());
            var output =
                    merak.internal.ExpansionValues.fromDocument(
                            receipt.outputs()
                                    .get(action.equals("tail") ? "leaf" : "composite")
                                    .orElseThrow());
            if (action.equals("business")) {
                assertEquals(
                        "ordinary business data",
                        output.require(GraphEvolutionResult.OUTPUT_KEY, String.class));
                assertEquals(42, output.require("value", Integer.class));
            } else if (action.equals("forged"))
                assertEquals(
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                        GraphEvolutionResult.from(output).mode());
            else if (action.equals("tail"))
                assertEquals(42, output.require("value", Integer.class));
            else {
                var inner = GraphEvolutionResult.from(output);
                assertEquals(42, inner.result().require("answer", Integer.class));
                assertEquals(Set.of("leaf"), inner.outputs().asMap().keySet());
            }
            assertEquals(Set.of("business", "forged").contains(action) ? 1 : 2, calls.get());
            assertEquals(
                    Set.of("business", "forged").contains(action) ? 1 : 2,
                    handle.graphEvolutionUsage().orElseThrow().appliedOperations());
        }
    }
}
