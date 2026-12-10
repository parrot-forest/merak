package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionRegionContractTest {
    private static final TaskReference TASK = new TaskReference("unit", "1");

    private static TaskRegistry tasks() {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                TASK,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> context -> fail("Compilation invoked a factory"));
    }

    private static GraphEvolutionPolicy policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(TASK)
                .allowNestedEvolution(true)
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH, GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private static Values definition(Object region) {
        return Values.copyOf(
                Map.of(
                        "schemaVersion",
                        1,
                        "nodes",
                        List.of(
                                Map.of(
                                        "id",
                                        "target",
                                        "tasks",
                                        List.of(Map.of("type", "unit", "version", "1"))),
                                Map.of(
                                        "id",
                                        "planner",
                                        "inheritEvolution",
                                        true,
                                        "tasks",
                                        List.of(Map.of("type", "unit", "version", "1")))),
                        "evolutionRegions",
                        List.of(region)));
    }

    private static Map<String, Object> region() {
        return new LinkedHashMap<>(
                Map.of(
                        "name",
                        "r",
                        "controller",
                        "planner",
                        "members",
                        List.of("target"),
                        "ttlMillis",
                        1000));
    }

    @Test
    void executableDocumentsRoundTripRegionsWithExactIdentityWithoutInvokingAnyFactory() {
        var tasks = tasks();
        var p = policy(tasks);
        var document = GraphDocument.of(definition(region()));
        var graph =
                p.compile(
                                GraphDocument.fromValues(document.toValues()),
                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                false)
                        .graph();
        assertEquals(
                new EvolutionRegion("r", "planner", Set.of("target"), Duration.ofSeconds(1)),
                graph.evolutionRegions().get("r"));
        assertNotEquals(
                graph.plan().definitionHash("host.1"),
                graph.withoutEvolutionRegions(Set.of("r")).plan().definitionHash("host.1"));
        var changed = region();
        changed.put("ttlMillis", 1001);
        assertNotEquals(
                graph.plan().definitionHash("host.1"),
                p.compile(
                                GraphDocument.of(definition(changed)),
                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                false)
                        .graph()
                        .plan()
                        .definitionHash("host.1"));
        assertTrue(graph.plan().toJson().contains("\"formatVersion\":17"));
        assertEquals(
                Set.of("r"),
                graph.withNodes(List.copyOf(graph.nodes().values())).evolutionRegions().keySet());
    }

    @Test
    void malformedRegionDocumentsFailWithoutGrantingAuthority() {
        var p = policy(tasks());
        var variants = new ArrayList<Map<String, Object>>();
        for (String missing : List.of("name", "controller", "members", "ttlMillis")) {
            var row = region();
            row.remove(missing);
            variants.add(row);
        }
        for (Object invalid : List.of(0, -1, 0.5, "1000", Long.MAX_VALUE)) {
            var row = region();
            row.put("ttlMillis", invalid);
            variants.add(row);
        }
        for (Object invalid :
                List.of(
                        List.of(),
                        List.of("target", "target"),
                        List.of("planner"),
                        List.of("missing"),
                        "target")) {
            var row = region();
            row.put("members", invalid);
            variants.add(row);
        }
        var extra = region();
        extra.put("authority", "all");
        variants.add(extra);
        for (var row : variants)
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            p.compile(
                                    GraphDocument.of(definition(row)),
                                    GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                    false),
                    row::toString);
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphDocument.of(definition(region())).compile(tasks()));
    }

    @Test
    void barrierCyclesAreCheckedAcrossControllersAndAllDeclarations() {
        var p = policy(tasks());
        var bound = tasks().bind(TASK, Values.empty());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .evolvingNode("a", List.of(), p, bound)
                                .evolvingNode("b", List.of(), p, bound)
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "r", "a", Set.of("b"), Duration.ofSeconds(1)))
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "s", "b", Set.of("a"), Duration.ofSeconds(1)))
                                .build());
    }
}
