package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimePatchInputContractTest {
    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        async ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of("parameter", "source-output")
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        async,
                                                                                        policy,
                                                                                        kind))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void patchContractRejectionKeepsItsInputReasonAndNeverInstallsOrExecutesAnyReplacement(
            boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy, String kind)
            throws Exception {
        var factories = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var ref = new TaskReference("patch.contract.leaf", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(ref)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var definition =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                List.of("planner"),
                                "tasks",
                                List.of(Map.of("type", ref.type(), "version", ref.version()))));
        if (kind.equals("parameter"))
            definition.put(
                    "inputBindings",
                    Map.of(
                            "seed",
                            Map.of(
                                    "from",
                                    "parameter",
                                    "key",
                                    "private_missing_parameter",
                                    "required",
                                    true)));
        var request =
                GraphEvolutionRequest.patch(
                                "contract",
                                0,
                                GraphPatch.builder().replaceNode(Values.copyOf(definition)).build())
                        .withFailurePolicy(failurePolicy);
        var bindings =
                kind.equals("source-output")
                        ? NodeBindings.builder()
                                .outputSchema(
                                        ConfigurationSchema.of(
                                                "{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"integer\"}},\"required\":[\"value\"]}"))
                                .build()
                        : NodeBindings.none();
        Supplier<Task> source =
                async
                        ? () ->
                                (AsyncTask)
                                        context ->
                                                CompletableFuture.completedFuture(
                                                        TaskOutcome.evolving(
                                                                Values.of("value", "bad"),
                                                                Values.empty(),
                                                                request))
                        : () ->
                                context -> {
                                    context.setOutput("value", "bad");
                                    context.requestGraphEvolution(request);
                                };
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                bindings,
                                NodeExecutionPolicy.defaults(),
                                policy,
                                source)
                        .node(
                                "future",
                                List.of("planner"),
                                () ->
                                        context -> {
                                            oldCalls.incrementAndGet();
                                            context.setResult("answer", 7);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("patch.contract", graph));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            var topology = handle.topologySnapshots().get("/");
            assertEquals(0, topology.revision());
            assertTrue(topology.retired().isEmpty());
            assertEquals(0, topology.active().get("future").node().identity().generation());
            assertEquals(0, factories.get());
            assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            var operation = handle.graphEvolutions(8, 65536).operations().get(0);
            assertFalse(operation.accepted());
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.INPUT_CONTRACT), operation.reason());
            assertEquals(GraphEvolutionSnapshot.Phase.REJECTED, operation.phase());
            if (kind.equals("parameter")
                    && failurePolicy == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME) {
                assertTrue(result.isSucceed());
                assertEquals(7, result.result().get("answer", Integer.class).get());
                assertEquals(1, oldCalls.get());
                var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.INPUT_CONTRACT),
                        receipt.failureReason());
            } else {
                assertTrue(result.isFailed());
                assertEquals(0, oldCalls.get());
                var error = assertInstanceOf(GraphEvolutionException.class, result.cause());
                assertEquals(GraphEvolutionException.Reason.INPUT_CONTRACT, error.reason());
                assertFalse(error.toString().contains("private_"));
            }
        }
    }
}
