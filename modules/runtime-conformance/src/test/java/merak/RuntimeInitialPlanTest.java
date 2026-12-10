package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeInitialPlanTest {
    @Test
    void aSuccessfulPatchCannotChangeTheMeaningOfTheOriginalHandlePlan() throws Exception {
        var ref = new TaskReference("replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> context.setResult("answer", 42));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(ref)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .removeNode("old")
                        .addNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "new",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                ref.type(),
                                                                "version",
                                                                "1")))))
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
                                                        GraphEvolutionRequest.patch(
                                                                "change", 0, patch)))
                        .node(
                                "old",
                                List.of("planner"),
                                () -> context -> fail("Retired node executed"))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("initial.plan", graph));
            assertTrue(handle.await().isSucceed());
            assertEquals(
                    Set.of("planner", "new"),
                    handle.topologySnapshots().get("/").plan().nodes().keySet());
            assertSame(
                    graph.plan(),
                    handle.plan().orElseThrow(),
                    "The initial plan must remain available after topology evolution");
        }
    }
}
