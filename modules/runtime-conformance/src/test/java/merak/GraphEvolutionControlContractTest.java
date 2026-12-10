package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class GraphEvolutionControlContractTest {
    private static GraphDocument document() {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "unit",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type", "unit", "version",
                                                                "1")))))));
    }

    private static GraphEvolutionRequest request() {
        return GraphEvolutionRequest.subgraph("op", document(), Values.empty());
    }

    private static MerakTaskContext context() {
        var result =
                new MerakTaskContext(
                        UUID.randomUUID(), "unit", Values.empty(), Map.of(), () -> false);
        result.initializeControls(
                NodeControls.branch(Map.of("next", "sink")), Map.of(), Optional.empty());
        result.initializeGraphEvolution(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH));
        result.initializeFanOuts(Set.of("children"));
        result.initializeLoops(Set.of("rounds"));
        return result;
    }

    @Test
    void newOutcomeIsExclusiveAndAllOriginalConstructorsRetainTheirMeanings() {
        var request = request();
        var waiting =
                new WaitRequest(
                        "wait",
                        Values.empty(),
                        ConfigurationSchema.anyObject(),
                        Duration.ofSeconds(1),
                        1024);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(waiting),
                                Optional.of(request)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                Optional.of(Set.of()),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(request)));
        assertThrows(
                NullPointerException.class,
                () ->
                        new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                null));
        assertEquals(
                request,
                TaskOutcome.evolving(Values.empty(), Values.empty(), request)
                        .evolution()
                        .orElseThrow());
        assertTrue(
                new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty())
                        .evolution()
                        .isEmpty());
        assertTrue(
                new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(waiting),
                                java.util.Optional.empty())
                        .evolution()
                        .isEmpty());
    }

    @Test
    void contextRejectsBothOrdersOfMixedActionsAndDefaultsToNoEvolution() {
        var manual =
                new MerakTaskContext(
                        UUID.randomUUID(), "unit", Values.empty(), Map.of(), () -> false);
        assertEquals(
                GraphEvolutionException.Reason.DISABLED,
                assertThrows(
                                GraphEvolutionException.class,
                                () -> manual.requestGraphEvolution(request()))
                        .reason());
        var first = context();
        first.requestGraphEvolution(request());
        assertThrows(GraphEvolutionException.class, () -> first.requestGraphEvolution(request()));
        assertThrows(
                InvalidLoopRequestException.class,
                () ->
                        first.requestLoop(
                                new LoopRequest(
                                        "rounds", Values.empty(), java.util.Optional.empty())));
        assertThrows(
                InvalidFanOutRequestException.class,
                () -> first.requestFanOut(new FanOutRequest("children", List.of())));
        assertThrows(
                InvalidWaitRequestException.class,
                () ->
                        first.requestEventWait(
                                new WaitRequest(
                                        "w",
                                        Values.empty(),
                                        ConfigurationSchema.anyObject(),
                                        Duration.ofSeconds(1),
                                        1024)));
        assertThrows(InvalidBranchSelectionException.class, () -> first.selectBranches(Set.of()));
        for (int mode = 0; mode < 4; mode++) {
            var second = context();
            switch (mode) {
                case 0 ->
                        second.requestLoop(
                                new LoopRequest(
                                        "rounds", Values.empty(), java.util.Optional.empty()));
                case 1 -> second.requestFanOut(new FanOutRequest("children", List.of()));
                case 2 ->
                        second.requestEventWait(
                                new WaitRequest(
                                        "w",
                                        Values.empty(),
                                        ConfigurationSchema.anyObject(),
                                        Duration.ofSeconds(1),
                                        1024));
                default -> second.selectBranches(Set.of("next"));
            }
            assertThrows(
                    GraphEvolutionException.class, () -> second.requestGraphEvolution(request()));
        }
        assertThrows(IllegalStateException.class, () -> first.initializeGraphEvolution(Set.of()));
        assertThrows(NullPointerException.class, () -> first.requestGraphEvolution(null));
    }

    @Test
    void requestParametersAndResultDataHaveBoundedFrozenContracts() {
        var source = new ArrayList<>(List.of("private-marker"));
        var request =
                GraphEvolutionRequest.rewriteSelf("rewrite", document(), Values.of("data", source));
        source.clear();
        assertEquals(List.of("private-marker"), request.parameters().require("data", List.class));
        assertFalse(request.toString().contains("private-marker"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphEvolutionRequest(
                                "../bad",
                                GraphEvolutionMode.REWRITE_SELF,
                                0,
                                document(),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphEvolutionRequest(
                                "op",
                                GraphEvolutionMode.REWRITE_SELF,
                                -1,
                                document(),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphEvolutionRequest.subgraph(
                                "op", document(), Values.of("bad", new Object())));
        var result =
                new GraphEvolutionResult(
                        "op",
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        document().contentHash(),
                        Values.empty(),
                        Values.of("answer", 42),
                        merak.api.GraphEvolutionResult.Status.COMPLETED,
                        java.util.Optional.empty());
        assertEquals(result, GraphEvolutionResult.from(result.toValues()));
        assertThrows(
                IllegalArgumentException.class, () -> GraphEvolutionResult.from(Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphEvolutionResult.from(
                                Values.of(
                                        GraphEvolutionResult.OUTPUT_KEY,
                                        Map.of("formatVersion", 2))));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionResult.Status.class)
    void allResultStatusesUseOneFormatAndRequireExplicitStatusAndFailureReason(
            GraphEvolutionResult.Status status) {
        var value =
                new GraphEvolutionResult(
                        "op",
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        document().contentHash(),
                        Values.empty(),
                        Values.empty(),
                        status,
                        status == GraphEvolutionResult.Status.COMPLETED
                                ? java.util.Optional.empty()
                                : java.util.Optional.of(
                                        GraphEvolutionException.Reason.STOP_NOT_CONFIRMED));
        assertEquals(value, GraphEvolutionResult.from(value.toValues()));
        var row =
                new java.util.LinkedHashMap<>(
                        (java.util.Map<String, Object>)
                                value.toValues()
                                        .get(GraphEvolutionResult.OUTPUT_KEY)
                                        .orElseThrow());
        assertEquals(3, row.get("formatVersion"));
        assertEquals(status.name(), row.get("status"));
        for (int previous : java.util.List.of(1, 2)) {
            var historical = new java.util.LinkedHashMap<>(row);
            historical.put("formatVersion", previous);
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            GraphEvolutionResult.from(
                                    Values.of(GraphEvolutionResult.OUTPUT_KEY, historical)));
        }
        for (String required : java.util.List.of("status", "failureReason")) {
            var incomplete = new java.util.LinkedHashMap<>(row);
            incomplete.remove(required);
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            GraphEvolutionResult.from(
                                    Values.of(GraphEvolutionResult.OUTPUT_KEY, incomplete)));
        }
        row.put(
                "failureReason",
                status == GraphEvolutionResult.Status.COMPLETED
                        ? java.util.List.of("STOP_NOT_CONFIRMED")
                        : java.util.List.of());
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphEvolutionResult.from(Values.of(GraphEvolutionResult.OUTPUT_KEY, row)));
    }

    @Test
    void evolutionPolicyChangesDefinitionIdentityButOldGraphsKeepTheirOriginalFormatAndDigest() {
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
                                ignored -> context -> {});
        var old =
                ActorAgentGraph.builder()
                        .node("n", List.of(), tasks.bind(ref, Values.empty()))
                        .build();
        var first =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(ref)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var second =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(ref)
                        .modes(Set.of(GraphEvolutionMode.REWRITE_SELF))
                        .build();
        var a =
                ActorAgentGraph.builder()
                        .evolvingNode("n", List.of(), first, tasks.bind(ref, Values.empty()))
                        .build();
        var b =
                ActorAgentGraph.builder()
                        .evolvingNode("n", List.of(), second, tasks.bind(ref, Values.empty()))
                        .build();
        assertTrue(old.plan().toJson().contains("\"formatVersion\":17"));
        assertTrue(a.plan().toJson().contains("\"formatVersion\":17"));
        assertNotEquals(a.plan().definitionHash("host.1"), b.plan().definitionHash("host.1"));
        assertNotEquals(old.plan(), a.plan());
        assertEquals(Map.of("n", first.contractHash()), a.plan().evolutionPolicies());
        assertThrows(
                UnsupportedOperationException.class, () -> a.plan().evolutionPolicies().clear());
    }
}
