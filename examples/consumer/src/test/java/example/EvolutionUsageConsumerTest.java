package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class EvolutionUsageConsumerTest {
    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void publishedJarReportsPrivateStructureAndActualInstancesWithoutRetainingGlobalReservations(
            GraphEvolutionMode mode) throws Exception {
        assertTrue(
                GraphEvolutionUsage.class
                        .getResource("GraphEvolutionUsage.class")
                        .toString()
                        .startsWith("jar:"));
        var unit = new TaskReference("unit", "1");
        var exposed = new TaskReference("exposed", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        unit,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> context.setResult("answer", 42));
        var child =
                ActorAgentGraph.builder()
                        .node("internal", List.of(), tasks.bind(unit, Values.empty()))
                        .output(
                                "answer",
                                ValueBinding.required(ValueReference.result("internal", "answer")))
                        .build();
        var body =
                new FanOutDefinition(
                        "private",
                        child,
                        new FanOutLimits(1, 1, 8, 1, 4096, 4096),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        FanOutDefinition.ResultMode.SINGLE_CHILD);
        tasks.registerComposedVersion(
                new TaskDescriptor(
                        exposed,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                body,
                ignored ->
                        context ->
                                context.requestFanOut(
                                        new FanOutRequest(
                                                body.name(),
                                                List.of(new FanOutItem("one", Values.empty())))));
        var node = new LinkedHashMap<String, Object>();
        node.put("id", "generated");
        node.put("tasks", List.of(Map.of("type", exposed.type(), "version", "1")));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) node.put("dependsOn", List.of("planner"));
        var request =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "change",
                                0,
                                GraphPatch.builder().addNode(Values.copyOf(node)).build())
                        : new GraphEvolutionRequest(
                                "change",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node)))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(exposed)
                        .modes(Set.of(mode))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("usage.jar", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (!handle.graphEvolutionUsage()
                                        .map(GraphEvolutionUsage::sealed)
                                        .orElse(false)
                                || engine.resourceStatistics().admittedNodes() != 0)
                            Thread.sleep(1);
                    });
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(handle.id(), usage.runId());
            assertEquals(1, usage.proposedOperations());
            assertEquals(1, usage.appliedOperations());
            assertEquals(2, usage.generatedNodes());
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0, usage.generatedEdges());
            assertEquals(2, usage.deepestTemplate());
            assertEquals(3, usage.admittedNodes());
            assertEquals(3, usage.attemptRecords());
            assertEquals(0, usage.reservedCandidateNodes());
            assertEquals(request.documentBytes(), usage.documentBytes());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
        }
    }
}
