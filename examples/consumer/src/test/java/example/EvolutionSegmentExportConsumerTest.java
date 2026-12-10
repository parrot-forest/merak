package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class EvolutionSegmentExportConsumerTest {
    private static final TaskReference STEP = new TaskReference("consumer.segment.export", "1");

    private static GraphDocument document(String id, String action) {
        if (action.equals("collision"))
            return GraphDocument.of(
                    Values.copyOf(
                            Map.of(
                                    "schemaVersion",
                                    1,
                                    "nodes",
                                    List.of(
                                            Map.of(
                                                    "id",
                                                    "composite",
                                                    "dependsOn",
                                                    List.of("leaf"),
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
                                                                    Map.of("action", "tail")))),
                                            Map.of(
                                                    "id",
                                                    "leaf",
                                                    "tasks",
                                                    List.of(
                                                            Map.of(
                                                                    "type",
                                                                    STEP.type(),
                                                                    "version",
                                                                    STEP.version(),
                                                                    "config",
                                                                    Map.of(
                                                                            "action",
                                                                            "prior"))))))));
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
    @ValueSource(strings = {"subgraph", "rewrite", "business", "forged", "tail", "collision"})
    void installedJarPreservesMixedPlansAndNeverTreatsBusinessValuesAsControl(String action)
            throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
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
                                case "prior" -> {
                                    context.setOutput("value", 7);
                                    context.setResult("answer", 7);
                                }
                                case "business" ->
                                        context.setOutput(
                                                GraphEvolutionResult.OUTPUT_KEY,
                                                "ordinary business data");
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
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var result = engine.submit(MerakJob.of("consumer.segment.export", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            boolean tail = Set.of("tail", "collision").contains(action);
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(Set.of(tail ? "leaf" : "composite"), receipt.outputs().asMap().keySet());
            var encoded = receipt.outputs().require(tail ? "leaf" : "composite", Map.class);
            var named = assertInstanceOf(Map.class, encoded.get("named"));
            if (action.equals("business"))
                assertEquals("ordinary business data", named.get(GraphEvolutionResult.OUTPUT_KEY));
            else if (tail) {
                assertEquals(42, named.get("value"));
                assertEquals(Values.of("answer", 42), receipt.result());
            } else assertInstanceOf(Map.class, named.get(GraphEvolutionResult.OUTPUT_KEY));
            assertEquals(
                    action.equals("collision")
                            ? 3
                            : Set.of("business", "forged").contains(action) ? 1 : 2,
                    calls.get());
        }
    }
}
