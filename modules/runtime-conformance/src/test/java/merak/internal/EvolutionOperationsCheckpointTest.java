package merak.internal;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.Arguments;
import java.util.*;
import java.time.Instant;
import java.math.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionOperationsCheckpointTest {
    private static final String POLICY = "a".repeat(64);
    private static final Instant DEADLINE = Instant.parse("2030-01-01T00:00:00Z");

    private static Values typed() {
        var map = new merak.core.base.ValueMap();
        map.setObject("integer", 1);
        map.setObject("long", 1L);
        map.setObject("decimal", new BigDecimal("1.00"));
        map.setObject("big", new BigInteger("123456789012345678901234567890"));
        map.setObject(7L);
        return Values.from(map);
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode) {
        var config = new LinkedHashMap<String, Object>(typed().asMap());
        config.put("private", "private-configuration-marker");
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "unit",
                                "tasks",
                                List.of(Map.of("type", "unit", "version", "1", "config", config))));
        return new GraphEvolutionRequest(
                "same",
                mode,
                0,
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? null
                        : GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(node.asMap())))),
                mode == GraphEvolutionMode.PATCH_SCOPE ? Values.empty() : typed(),
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphPatch.builder().addNode(node).build()
                        : null,
                mode == GraphEvolutionMode.PATCH_SCOPE ? new UUID(0, 42) : null,
                GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME,
                DEADLINE);
    }

    private static AttemptIdentity source(UUID id) {
        return new AttemptIdentity(
                new NodeIdentity(id, "/scope/", "planner", 3, 2), 4, UUID.randomUUID(), 1, 7);
    }

    private static Values with(Values original, String key, Object value) {
        var data = new LinkedHashMap<>(original.asMap());
        data.put(key, value);
        return Values.copyOf(data);
    }

    static java.util.stream.Stream<Arguments> modesAndStates() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                java.util.stream.Stream.of(
                                                "PROPOSED",
                                                "APPLIED",
                                                "COMPLETED",
                                                "REJECTED",
                                                "FAILED",
                                                "CANCELLED",
                                                "NO_RECEIPT_REJECTED",
                                                "NO_RECEIPT_FAILED")
                                        .map(state -> Arguments.of(mode, state)));
    }

    private static void settle(
            EvolutionOperations operations,
            EvolutionOperations.Entry entry,
            GraphEvolutionRequest request,
            String state) {
        if (List.of("APPLIED", "COMPLETED", "FAILED", "CANCELLED", "NO_RECEIPT_FAILED")
                .contains(state)) {
            var manifest =
                    new GraphBindingManifest(
                            request.contentHash(),
                            "b".repeat(64),
                            "handlers.1",
                            POLICY,
                            List.of(),
                            List.of());
            boolean patch = request.mode() == GraphEvolutionMode.PATCH_SCOPE;
            operations.admit(
                    entry,
                    operations.prepareAdmission(
                            entry,
                            patch
                                    ? entry.key().scope()
                                    : entry.key().scope() + "e." + entry.source().id() + "/",
                            0,
                            patch ? 1 : 0,
                            manifest,
                            new GraphStructureCost(1, 0, 1),
                            1));
        }
        if (state.equals("COMPLETED"))
            entry.finish(
                    new GraphEvolutionResult(
                            request.operationId(),
                            request.mode(),
                            request.contentHash(),
                            Values.of("private", "private-output-marker"),
                            typed(),
                            merak.api.GraphEvolutionResult.Status.COMPLETED,
                            java.util.Optional.empty()),
                    null);
        else if (state.equals("CANCELLED"))
            entry.finish(
                    null,
                    new java.util.concurrent.CancellationException("private-cancellation-marker"));
        else if (state.contains("REJECTED"))
            entry.finish(
                    state.startsWith("NO_RECEIPT")
                            ? null
                            : GraphEvolutionResult.failed(
                                    request,
                                    false,
                                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY),
                    new GraphEvolutionException(
                            GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY));
        else if (state.contains("FAILED"))
            entry.finish(
                    state.startsWith("NO_RECEIPT")
                            ? null
                            : GraphEvolutionResult.failed(
                                    request, true, GraphEvolutionException.Reason.EXECUTION_FAILED),
                    new IllegalStateException("private-exception-marker"));
    }

    static Values stored(UUID id, Values checkpoint) {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var ref = new TaskReference("metadata", "1");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError("Checkpoint must not construct tasks");
                                });
        var graph =
                ActorAgentGraph.builder()
                        .node("metadata", List.of(), registry.bind(ref, Values.empty()))
                        .build();
        var reference = PublishedGraph.prepare("metadata", "1", "handlers.1", graph).reference();
        try (var store = new JdbcRunStore(data)) {
            store.initialize();
            var run =
                    new StoredRun(
                            id,
                            0,
                            1,
                            reference,
                            new TaskReference("operations", "1"),
                            Instant.now(),
                            Optional.empty(),
                            RunState.RUNNING,
                            true,
                            checkpoint);
            assertTrue(store.create(run));
            return store.load(id).orElseThrow().checkpoint();
        }
    }

    @ParameterizedTest
    @MethodSource("modesAndStates")
    void realJdbcRetainsTypedFullRequestLogicalDedupeStateAndReceiptsAcrossTwoOwners(
            GraphEvolutionMode mode, String state) {
        var id = UUID.randomUUID();
        var source = source(id);
        var request = request(mode);
        var original = new EvolutionOperations();
        var entry = original.reserve(source, request, POLICY, 1);
        settle(original, entry, request, state);
        var checkpoint = stored(id, original.checkpoint());
        var recovered = EvolutionOperations.restore(id, 2, checkpoint, 1);
        var restored = recovered.lookup("/scope/", request, POLICY).orElseThrow();
        assertEquals(request, restored.request());
        assertEquals(request.proposalHash(), restored.proposalHash());
        assertEquals(entry.state(), restored.state());
        assertEquals(entry.accepted(), restored.accepted());
        assertEquals(entry.receipt(), restored.receipt());
        assertEquals(
                entry.terminal() ? source : CheckpointValues.owned(source, 2), restored.source());
        if (entry.failure() != null) {
            assertNotNull(restored.failure());
            assertFalse(restored.failure().toString().contains("private-"));
            assertNull(restored.failure().getCause());
        }
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        recovered.lookup(
                                "/scope/",
                                request.withAdmissionDeadline(DEADLINE.plusSeconds(1)),
                                POLICY));
        assertThrows(
                GraphEvolutionException.class,
                () -> recovered.lookup("/scope/", request, "b".repeat(64)));
        assertThrows(
                GraphEvolutionException.class,
                () -> recovered.reserve(source(id), request, POLICY, 1));
        var actualData = recovered.checkpoint().asMap().toString();
        assertTrue(actualData.contains("private-configuration-marker"));
        assertEquals(state.equals("COMPLETED"), actualData.contains("private-output-marker"));
        assertFalse(actualData.contains("private-exception-marker"));
        assertFalse(actualData.contains("private-cancellation-marker"));
        var again =
                EvolutionOperations.restore(id, 3, stored(id, recovered.checkpoint()), 1)
                        .lookup("/scope/", request, POLICY)
                        .orElseThrow();
        assertEquals(entry.state(), again.state());
        assertEquals(entry.receipt(), again.receipt());
        assertEquals(entry.terminal() ? source : CheckpointValues.owned(source, 3), again.source());
        if (state.equals("APPLIED")) {
            again.finish(
                    new GraphEvolutionResult(
                            request.operationId(),
                            mode,
                            request.contentHash(),
                            Values.empty(),
                            Values.of("answer", 42),
                            merak.api.GraphEvolutionResult.Status.COMPLETED,
                            java.util.Optional.empty()),
                    null);
            assertEquals(42, again.receipt().result().require("answer", Integer.class));
        }
    }

    @Test
    void captureKeepsEarlierStateWhenALiveOperationIsLaterAcceptedAndSettled() {
        var id = UUID.randomUUID();
        var request = request(GraphEvolutionMode.EXECUTE_SUBGRAPH);
        var original = new EvolutionOperations();
        var source = source(id);
        var entry = original.reserve(source, request, POLICY, 2);
        var image = original.checkpoint();
        var captured = original.captureCheckpoint();
        settle(original, entry, request, "COMPLETED");
        assertEquals(image, captured.get());
        var restored =
                EvolutionOperations.restore(id, 2, captured.get(), 2)
                        .lookup("/scope/", request, POLICY)
                        .orElseThrow();
        assertEquals(EvolutionOperations.State.VALIDATING, restored.state());
        assertNull(restored.receipt());
        assertFalse(restored.accepted());
        assertThrows(
                UnsupportedOperationException.class,
                () -> captured.get().require("operations", List.class).clear());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "version",
                "unknown",
                "capacity",
                "duplicate",
                "scope",
                "run",
                "epoch",
                "hash",
                "policy",
                "request_version",
                "request_unknown",
                "request_hash",
                "state",
                "accepted",
                "missing_receipt",
                "failure",
                "receipt_identity",
                "receipt_mode",
                "receipt_hash"
            })
    void invalidLogicalOperationCannotBeRestoredOrReplaceTheOriginalLedger(String corruption) {
        var id = UUID.randomUUID();
        var request = request(GraphEvolutionMode.EXECUTE_SUBGRAPH);
        var original = new EvolutionOperations();
        var entry = original.reserve(source(id), request, POLICY, 1);
        settle(original, entry, request, "COMPLETED");
        var checkpoint = original.checkpoint();
        var row = CheckpointValues.object(CheckpointValues.list(checkpoint, "operations").get(0));
        var proposal = CheckpointValues.object(CheckpointValues.get(row, "request"));
        Values changed =
                switch (corruption) {
                    case "version" -> with(row, "unknown", true);
                    case "unknown" -> with(row, "unknown", true);
                    case "capacity", "duplicate" -> row;
                    case "scope" -> with(row, "scope", "/other/");
                    case "run" ->
                            with(
                                    row,
                                    "source",
                                    with(
                                                    CheckpointValues.object(
                                                            CheckpointValues.get(row, "source")),
                                                    "node",
                                                    CheckpointValues.node(
                                                            new NodeIdentity(
                                                                    UUID.randomUUID(),
                                                                    "/scope/",
                                                                    "planner",
                                                                    3,
                                                                    2)))
                                            .asMap());
                    case "epoch" ->
                            with(
                                    row,
                                    "source",
                                    with(
                                                    CheckpointValues.object(
                                                            CheckpointValues.get(row, "source")),
                                                    "ownerEpoch",
                                                    2)
                                            .asMap());
                    case "hash" -> with(row, "proposalHash", "b".repeat(64));
                    case "policy" -> with(row, "policyHash", "private-marker");
                    case "request_version" ->
                            with(row, "request", with(proposal, "formatVersion", 2).asMap());
                    case "request_unknown" ->
                            with(row, "request", with(proposal, "sdk", "private-marker").asMap());
                    case "request_hash" ->
                            with(
                                    row,
                                    "request",
                                    with(
                                                    proposal,
                                                    "parameters",
                                                    ExpansionValues.document(
                                                            Values.of("changed", true)))
                                            .asMap());
                    case "state" -> with(row, "state", "PROPOSED");
                    case "accepted" -> with(row, "accepted", false);
                    case "missing_receipt" -> with(row, "receipt", List.of());
                    case "failure" -> with(row, "failure", List.of("EXECUTION_FAILED"));
                    case "receipt_identity" ->
                            with(
                                    row,
                                    "receipt",
                                    List.of(
                                            new GraphEvolutionResult(
                                                            "another",
                                                            request.mode(),
                                                            request.contentHash(),
                                                            Values.empty(),
                                                            Values.empty(),
                                                            merak.api.GraphEvolutionResult.Status
                                                                    .COMPLETED,
                                                            java.util.Optional.empty())
                                                    .toValues()
                                                    .asMap()));
                    case "receipt_mode" ->
                            with(
                                    row,
                                    "receipt",
                                    List.of(
                                            new GraphEvolutionResult(
                                                            request.operationId(),
                                                            GraphEvolutionMode.REWRITE_SELF,
                                                            request.contentHash(),
                                                            Values.empty(),
                                                            Values.empty(),
                                                            merak.api.GraphEvolutionResult.Status
                                                                    .COMPLETED,
                                                            java.util.Optional.empty())
                                                    .toValues()
                                                    .asMap()));
                    case "receipt_hash" ->
                            with(
                                    row,
                                    "receipt",
                                    List.of(
                                            new GraphEvolutionResult(
                                                            request.operationId(),
                                                            request.mode(),
                                                            "b".repeat(64),
                                                            Values.empty(),
                                                            Values.empty(),
                                                            merak.api.GraphEvolutionResult.Status
                                                                    .COMPLETED,
                                                            java.util.Optional.empty())
                                                    .toValues()
                                                    .asMap()));
                    default -> throw new AssertionError(corruption);
                };
        Values invalid =
                corruption.equals("version")
                        ? with(checkpoint, "formatVersion", 2)
                        : with(
                                checkpoint,
                                "operations",
                                corruption.equals("duplicate")
                                        ? List.of(changed.asMap(), changed.asMap())
                                        : List.of(changed.asMap()));
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                EvolutionOperations.restore(
                                        id, 2, invalid, corruption.equals("capacity") ? 0 : 2));
        assertNull(failure.getCause());
        assertFalse(failure.toString().contains("private-marker"));
        assertEquals(checkpoint, original.checkpoint());
    }
}
