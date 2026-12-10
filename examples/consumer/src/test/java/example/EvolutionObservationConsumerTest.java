package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class EvolutionObservationConsumerTest {
    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void publishedJarKeepsInitialPlanAndProvidesBoundedMetadataAfterEventHistoryWasDropped(
            GraphEvolutionMode mode) throws Exception {
        assertTrue(
                GraphEvolutionPage.class
                        .getResource("GraphEvolutionPage.class")
                        .toString()
                        .startsWith("jar:"));
        var ref = new TaskReference("unit", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context ->
                                                context.setResult(
                                                        "secret", "private-result-marker"));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(ref)
                        .modes(Set.of(mode))
                        .build();
        var body = new LinkedHashMap<String, Object>();
        body.put("id", "generated");
        body.put(
                "tasks",
                List.of(
                        Map.of(
                                "type",
                                ref.type(),
                                "version",
                                ref.version(),
                                "config",
                                Map.of("secret", "private-config-marker"))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) body.put("dependsOn", List.of("planner"));
        var request =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "change",
                                0,
                                GraphPatch.builder().addNode(Values.copyOf(body)).build())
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
                                                        List.of(body)))),
                                Values.of("secret", "private-parameter-marker"),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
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
                                .eventHistoryCapacity(4)
                                .build())) {
            var handle = engine.submit(MerakJob.of("observation.jar", graph));
            assertTrue(handle.await().isSucceed());
            assertEquals(Set.of("planner"), handle.plan().orElseThrow().nodes().keySet());
            assertEquals(
                    mode == GraphEvolutionMode.PATCH_SCOPE
                            ? Set.of("planner", "generated")
                            : Set.of("planner"),
                    handle.effectivePlan("/").orElseThrow().nodes().keySet());
            assertEquals(
                    mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                    handle.topologySnapshot("/", -1).orElseThrow().revision());
            var page = handle.graphEvolutions(1, 10000);
            assertFalse(page.hasMore());
            assertEquals(1, page.operations().size());
            var operation = page.operations().get(0);
            assertEquals(GraphEvolutionSnapshot.Phase.COMPLETED, operation.phase());
            assertTrue(operation.accepted());
            assertEquals(request.proposalHash(), operation.proposalHash());
            assertEquals(handle.id(), operation.sourceAttempt().node().runId());
            assertEquals(
                    Optional.of(
                            new GraphEvolutionSnapshot.ResultReference(
                                    handle.id(), "/", "change", request.contentHash())),
                    operation.resultReference());
            assertTrue(handle.events().droppedHistory() > 0);
            assertTrue(handle.graphEvolutions(page.nextCursor(), 1, 10000).operations().isEmpty());
            assertFalse(page.toValues().asMap().toString().contains("private-"));
            assertThrows(IllegalArgumentException.class, () -> handle.graphEvolutions(1, 256));
            assertEquals(page, handle.graphEvolutions(1, 10000));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            handle.graphEvolutions(
                                    new GraphEvolutionCursor(handle.id(), page.lastSequence() + 1),
                                    1,
                                    10000));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            handle.graphEvolutions(
                                    GraphEvolutionCursor.beginning(UUID.randomUUID()), 1, 10000));
            assertThrows(IllegalArgumentException.class, () -> handle.graphEvolutions(257, 10000));
            assertThrows(IllegalArgumentException.class, () -> handle.graphEvolutions(1, 1048577));
        }
    }
}
