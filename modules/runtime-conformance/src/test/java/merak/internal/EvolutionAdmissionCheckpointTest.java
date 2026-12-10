package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionAdmissionCheckpointTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    @Test
    void emptyAndPendingOperationsSaveZeroSequenceAndExplicitAdmission() {
        var id = UUID.randomUUID();
        var operations = new EvolutionOperations();
        var empty = operations.checkpoint();
        var policy = policy();
        operations.reserve(
                source(id),
                request(GraphEvolutionMode.EXECUTE_SUBGRAPH, "pending"),
                policy.contractHash(),
                2);
        var pending = operations.checkpoint();
        for (var image : List.of(empty, pending)) {
            assertEquals(4, CheckpointValues.number(image, "formatVersion"));
            assertEquals(0, CheckpointValues.number(image, "admissionSequence"));
            assertDoesNotThrow(() -> EvolutionOperations.restore(id, 2, image, 2));
            var missing = new LinkedHashMap<>(image.asMap());
            missing.remove("admissionSequence");
            assertThrows(
                    InvalidCheckpointException.class,
                    () -> EvolutionOperations.restore(id, 2, Values.copyOf(missing), 2));
            for (int version : List.of(1, 2, 3, 5)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                EvolutionOperations.restore(
                                        id, 2, replace(image, "formatVersion", version), 2));
            }
        }
        var row = CheckpointValues.object(CheckpointValues.list(pending, "operations").get(0));
        assertTrue(CheckpointValues.list(row, "admission").isEmpty());
        var missing = new LinkedHashMap<>(row.asMap());
        missing.remove("admission");
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        EvolutionOperations.restore(
                                id, 2, replace(pending, "operations", List.of(missing)), 2));
    }

    private static TaskRegistry tasks() {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                UNIT,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            throw new AssertionError("Archiving must not create a task");
                        });
    }

    private static GraphEvolutionPolicy policy() {
        return GraphEvolutionPolicy.builder(tasks(), "handlers.1")
                .allowTask(UNIT)
                .modes(EnumSet.allOf(GraphEvolutionMode.class))
                .build();
    }

    private static ActorAgentGraph base(GraphEvolutionPolicy policy) {
        var tasks = tasks();
        return ActorAgentGraph.builder()
                .evolvingNode("planner", List.of(), policy, tasks.bind(UNIT, Values.empty()))
                .node("future", List.of("planner"), tasks.bind(UNIT, Values.empty()))
                .build();
    }

    private static Values node(String name) {
        return Values.copyOf(
                Map.of(
                        "id",
                        name,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        "unit",
                                        "version",
                                        "1",
                                        "config",
                                        Map.of("private", "configuration")))));
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode, String operation) {
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            return GraphEvolutionRequest.patch(
                    operation, 0, GraphPatch.builder().replaceNode(node("future")).build());
        return new GraphEvolutionRequest(
                operation,
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(node("unit").asMap())))),
                Values.of("input", 42),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static AttemptIdentity source(UUID run) {
        return new AttemptIdentity(
                new NodeIdentity(run, "/", "planner", 0, 0), 1, UUID.randomUUID(), 1, 4);
    }

    private static EvolutionOperations.Admission prepare(
            EvolutionOperations operations,
            EvolutionOperations.Entry entry,
            GraphEvolutionPolicy policy) {
        var request = entry.request();
        if (request.mode() == GraphEvolutionMode.PATCH_SCOPE) {
            var compiled = policy.compilePatch(request.patch(), base(policy), true);
            return operations.prepareAdmission(
                    entry, "/", 0, 1, compiled.manifest(), compiled.cost(), 1);
        }
        var compiled = policy.compile(request.document(), request.mode(), true);
        return operations.prepareAdmission(
                entry,
                "/e." + entry.source().id() + "/",
                0,
                0,
                compiled.manifest(),
                compiled.cost(),
                compiled.graph().nodes().size());
    }

    private static Values replace(Values value, String name, Object next) {
        var data = new LinkedHashMap<>(value.asMap());
        data.put(name, next);
        return Values.copyOf(data);
    }

    static java.util.stream.Stream<Arguments> hardFailures() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                java.util.stream.Stream.of(
                                                GraphEvolutionException.Reason.LIMIT,
                                                GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                                                GraphEvolutionException.Reason.CANCELLED,
                                                GraphEvolutionException.Reason.DEADLINE)
                                        .map(reason -> Arguments.of(mode, reason)));
    }

    @ParameterizedTest
    @MethodSource("hardFailures")
    void acceptedHardFailureRetainsExactReasonAndCannotBecomeSuccessAcrossTwoJdbcOwners(
            GraphEvolutionMode mode, GraphEvolutionException.Reason reason) {
        var id = UUID.randomUUID();
        var policy = policy();
        var operations = new EvolutionOperations();
        var request =
                request(mode, "hard")
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var entry = operations.reserve(source(id), request, policy.contractHash(), 2);
        operations.admit(entry, prepare(operations, entry, policy));
        entry.finish(
                GraphEvolutionResult.failed(request, true, reason),
                new GraphEvolutionException(reason));
        assertEquals(Optional.of(reason), entry.failureReason());
        assertFalse(EvolutionOperations.returnsOutcome(request, entry.failure(), true));
        assertEquals(entry.failureReason(), operations.snapshot().entries().get(0).failureReason());
        for (long owner : List.of(2L, 3L)) {
            operations =
                    EvolutionOperations.restore(
                            id,
                            owner,
                            EvolutionOperationsCheckpointTest.stored(id, operations.checkpoint()),
                            2);
            var recovered = operations.lookup("/", request, policy.contractHash()).orElseThrow();
            assertEquals(Optional.of(reason), recovered.failureReason());
            assertEquals(Optional.of(reason), recovered.receipt().failureReason());
            assertEquals(entry.source(), recovered.source());
            assertEquals(entry.admission(), recovered.admission());
            assertFalse(EvolutionOperations.returnsOutcome(request, recovered.failure(), true));
            assertFalse(recovered.receipt().succeeded());
        }
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void allModesRetainExactManifestCostScopeAndSequenceAcrossJdbcAndRepeatedOwnership(
            GraphEvolutionMode mode) {
        var id = UUID.randomUUID();
        var policy = policy();
        var operations = new EvolutionOperations();
        var request = request(mode, "plan");
        var entry = operations.reserve(source(id), request, policy.contractHash(), 4);
        var admission = prepare(operations, entry, policy);
        var before = operations.checkpoint();
        operations.admit(entry, admission);
        assertEquals(4, before.require("formatVersion", Integer.class));
        assertEquals(4, operations.checkpoint().require("formatVersion", Integer.class));
        var recovered =
                EvolutionOperations.restore(
                        id,
                        2,
                        EvolutionOperationsCheckpointTest.stored(id, operations.checkpoint()),
                        4);
        var restored = recovered.lookup("/", request, policy.contractHash()).orElseThrow();
        assertEquals(admission, restored.admission().orElseThrow());
        assertEquals(CheckpointValues.owned(entry.source(), 2), restored.source());
        assertEquals(
                admission.manifest().definitionHash(),
                recovered
                        .recompile(restored, base(policy))
                        .plan()
                        .definitionHash(policy.handlerVersion()));
        restored.finish(
                new GraphEvolutionResult(
                        request.operationId(),
                        mode,
                        request.contentHash(),
                        Values.empty(),
                        Values.of("answer", 42),
                        merak.api.GraphEvolutionResult.Status.COMPLETED,
                        java.util.Optional.empty()),
                null);
        var again =
                EvolutionOperations.restore(
                        id,
                        3,
                        EvolutionOperationsCheckpointTest.stored(id, recovered.checkpoint()),
                        4);
        assertEquals(admission, again.admitted().get(0).admission().orElseThrow());
        assertEquals(restored.receipt(), again.admitted().get(0).receipt());
        assertEquals(restored.source(), again.admitted().get(0).source());
        var actualManifest = admission.manifest().toValues().asMap();
        assertEquals(
                Set.of(
                        "formatVersion",
                        "documentHash",
                        "definitionHash",
                        "handlerVersion",
                        "policyHash",
                        "tasks",
                        "graphs"),
                actualManifest.keySet());
        assertFalse(actualManifest.toString().contains("private"));
        assertFalse(actualManifest.toString().contains("configuration="));
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void recompileRejectsChangedHostCapabilitiesDefinitionAndCostBeforeAnyFactory(
            GraphEvolutionMode mode) {
        var id = UUID.randomUUID();
        var policy = policy();
        var operations = new EvolutionOperations();
        var entry = operations.reserve(source(id), request(mode, "plan"), policy.contractHash(), 2);
        operations.admit(entry, prepare(operations, entry, policy));
        var restored =
                EvolutionOperations.restore(
                        id,
                        2,
                        EvolutionOperationsCheckpointTest.stored(id, operations.checkpoint()),
                        2);
        var recovered = restored.admitted().get(0);
        var changed =
                GraphEvolutionPolicy.builder(tasks(), "handlers.2")
                        .allowTask(UNIT)
                        .modes(EnumSet.allOf(GraphEvolutionMode.class))
                        .build();
        assertEquals(
                InvalidCheckpointException.Reason.GRAPH,
                assertThrows(
                                InvalidCheckpointException.class,
                                () -> restored.recompile(recovered, base(changed)))
                        .reason());
        var noPolicy =
                ActorAgentGraph.builder()
                        .node("planner", List.of(), tasks().bind(UNIT, Values.empty()))
                        .build();
        assertThrows(
                InvalidCheckpointException.class, () -> restored.recompile(recovered, noPolicy));
        for (String corruption : List.of("definitionHash", "nodes")) {
            var checkpoint = operations.checkpoint();
            var row =
                    CheckpointValues.object(CheckpointValues.list(checkpoint, "operations").get(0));
            var admission = CheckpointValues.object(CheckpointValues.list(row, "admission").get(0));
            if (corruption.equals("nodes")) admission = replace(admission, "nodes", 999);
            else
                admission =
                        replace(
                                admission,
                                "manifest",
                                replace(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                admission, "manifest")),
                                                "definitionHash",
                                                "b".repeat(64))
                                        .asMap());
            var invalid =
                    replace(
                            checkpoint,
                            "operations",
                            List.of(replace(row, "admission", List.of(admission.asMap())).asMap()));
            var data = EvolutionOperations.restore(id, 2, invalid, 2);
            var failure =
                    assertThrows(
                            InvalidCheckpointException.class,
                            () -> data.recompile(data.admitted().get(0), base(policy)));
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private"));
        }
    }

    @Test
    void admissionOrderDiffersFromProposalOrderAndContinuesAfterCompletedScopesAndFailures() {
        var id = UUID.randomUUID();
        var policy = policy();
        var operations = new EvolutionOperations();
        var first =
                operations.reserve(
                        source(id),
                        request(GraphEvolutionMode.EXECUTE_SUBGRAPH, "first"),
                        policy.contractHash(),
                        6);
        var second =
                operations.reserve(
                        source(id),
                        request(GraphEvolutionMode.REWRITE_SELF, "second"),
                        policy.contractHash(),
                        6);
        var rejected =
                operations.reserve(
                        source(id),
                        request(GraphEvolutionMode.CONTINUE_WITH_GRAPH, "rejected"),
                        policy.contractHash(),
                        6);
        rejected.finish(null, new GraphEvolutionException(GraphEvolutionException.Reason.DEADLINE));
        operations.admit(second, prepare(operations, second, policy));
        second.finish(null, new IllegalStateException("private failure"));
        var captured = operations.captureCheckpoint();
        var saved = operations.checkpoint();
        operations.admit(first, prepare(operations, first, policy));
        assertEquals(saved, captured.get());
        assertEquals(
                List.of("second", "first"),
                operations.admitted().stream()
                        .map(entry -> entry.request().operationId())
                        .toList());
        var restored =
                EvolutionOperations.restore(
                        id,
                        2,
                        EvolutionOperationsCheckpointTest.stored(id, operations.checkpoint()),
                        6);
        assertEquals(
                List.of(1L, 2L),
                restored.admitted().stream()
                        .map(entry -> entry.admission().orElseThrow().sequence())
                        .toList());
        assertTrue(restored.admitted().get(0).terminal());
        assertTrue(restored.admitted().get(0).accepted());
        var next =
                restored.reserve(
                        CheckpointValues.owned(source(id), 2),
                        request(GraphEvolutionMode.CONTINUE_WITH_GRAPH, "next"),
                        policy.contractHash(),
                        6);
        var admission = prepare(restored, next, policy);
        assertEquals(3, admission.sequence());
        restored.admit(next, admission);
        assertThrows(IllegalStateException.class, () -> restored.admit(next, admission));
        assertEquals(3, restored.admitted().size());
        assertEquals(4, restored.size());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "sequence_zero",
                "sequence_gap",
                "count_zero",
                "count_large",
                "missing",
                "unknown",
                "scope",
                "revision",
                "manifest_document",
                "manifest_policy",
                "cost",
                "depth",
                "instance_nodes",
                "missing_manifest",
                "manifest_unknown",
                "duplicate_sequence"
            })
    void corruptArchiveIsRejectedWithoutReplacingTheOriginalLedger(String corruption) {
        var id = UUID.randomUUID();
        var policy = policy();
        var operations = new EvolutionOperations();
        var entry =
                operations.reserve(
                        source(id),
                        request(GraphEvolutionMode.EXECUTE_SUBGRAPH, "one"),
                        policy.contractHash(),
                        4);
        operations.admit(entry, prepare(operations, entry, policy));
        var two =
                operations.reserve(
                        source(id),
                        request(GraphEvolutionMode.REWRITE_SELF, "two"),
                        policy.contractHash(),
                        4);
        operations.admit(two, prepare(operations, two, policy));
        var original = operations.checkpoint();
        var rows = new ArrayList<Object>(CheckpointValues.list(original, "operations"));
        var row = CheckpointValues.object(rows.get(1));
        var admission = CheckpointValues.object(CheckpointValues.list(row, "admission").get(0));
        var manifest = CheckpointValues.object(CheckpointValues.get(admission, "manifest"));
        var changed =
                switch (corruption) {
                    case "sequence_zero" -> replace(admission, "sequence", 0);
                    case "sequence_gap" -> replace(admission, "sequence", 3);
                    case "duplicate_sequence" -> replace(admission, "sequence", 1);
                    case "scope" -> replace(admission, "scope", "/elsewhere/");
                    case "revision" -> replace(admission, "afterRevision", 1);
                    case "manifest_document" ->
                            replace(
                                    admission,
                                    "manifest",
                                    replace(manifest, "documentHash", "b".repeat(64)).asMap());
                    case "manifest_policy" ->
                            replace(
                                    admission,
                                    "manifest",
                                    replace(manifest, "policyHash", "b".repeat(64)).asMap());
                    case "manifest_unknown" ->
                            replace(
                                    admission,
                                    "manifest",
                                    replace(manifest, "private", "marker").asMap());
                    case "cost" -> replace(admission, "nodes", -1);
                    case "depth" -> replace(admission, "templateDepth", Long.MAX_VALUE);
                    case "instance_nodes" -> replace(admission, "instanceNodes", 2);
                    case "unknown" -> replace(admission, "extra", true);
                    default -> admission;
                };
        row =
                replace(
                        row,
                        "admission",
                        corruption.equals("missing") ? List.of() : List.of(changed.asMap()));
        if (corruption.equals("missing_manifest")) {
            var data = new LinkedHashMap<>(changed.asMap());
            data.remove("manifest");
            row = replace(row, "admission", List.of(data));
        }
        rows.set(1, row.asMap());
        var invalid = replace(original, "operations", rows);
        if (corruption.equals("count_zero")) invalid = replace(invalid, "admissionSequence", 0);
        if (corruption.equals("count_large")) invalid = replace(invalid, "admissionSequence", 3);
        var candidate = invalid;
        assertThrows(
                InvalidCheckpointException.class,
                () -> EvolutionOperations.restore(id, 2, candidate, 4));
        assertEquals(original, operations.checkpoint());
    }

    @Test
    void anonymousPatchRetainsMemoryCompatibilityButCannotBeExportedAsDurableDefinition() {
        var anonymous =
                ActorAgentGraph.builder().node("future", List.of(), () -> context -> {}).build();
        var policy = policy();
        var request = request(GraphEvolutionMode.PATCH_SCOPE, "patch");
        var compiled = policy.compilePatch(request.patch(), anonymous, false);
        // 替换全部匿名节点后定义已可发布；保留匿名节点的补丁仍只可内存执行。
        assertNotNull(compiled.manifest());
        var retained =
                ActorAgentGraph.builder()
                        .node("planner", List.of(), () -> context -> {})
                        .node("future", List.of("planner"), () -> context -> {})
                        .build();
        var memory = policy.compilePatch(request.patch(), retained, false);
        assertNull(memory.manifest());
        assertThrows(
                GraphEvolutionException.class,
                () -> policy.compilePatch(request.patch(), retained, true));
        var id = UUID.randomUUID();
        var operations = new EvolutionOperations();
        var entry = operations.reserve(source(id), request, policy.contractHash(), 2);
        operations.admit(
                entry, operations.prepareAdmission(entry, "/", 0, 1, null, memory.cost(), 1));
        assertEquals(
                InvalidCheckpointException.Reason.GRAPH,
                assertThrows(InvalidCheckpointException.class, operations::checkpoint).reason());
    }
}
