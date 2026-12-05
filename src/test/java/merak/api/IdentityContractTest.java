package merak.api;

import org.junit.jupiter.api.Test;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;

class IdentityContractTest {
    @Test
    void nodeAndAttemptRejectIncompleteOrNegativeDimensions() {
        UUID run = UUID.randomUUID();
        var node = NodeIdentity.root(run, "node");
        var id = UUID.randomUUID();
        assertEquals(new NodeIdentity(run, "/", "node", 0), node);
        assertThrows(NullPointerException.class, () -> NodeIdentity.root(null, "node"));
        assertThrows(NullPointerException.class, () -> new NodeIdentity(run, null, "node", 0));
        assertThrows(NullPointerException.class, () -> NodeIdentity.root(run, null));
        assertThrows(IllegalArgumentException.class, () -> new NodeIdentity(run, " ", "node", 0));
        assertThrows(IllegalArgumentException.class, () -> NodeIdentity.root(run, " "));
        assertThrows(IllegalArgumentException.class, () -> new NodeIdentity(run, "/", "node", -1));
        assertThrows(NullPointerException.class, () -> new AttemptIdentity(null, 1, id, 0, 1));
        assertThrows(NullPointerException.class, () -> new AttemptIdentity(node, 1, null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new AttemptIdentity(node, 0, id, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new AttemptIdentity(node, 1, id, -1, 1));
        assertThrows(IllegalArgumentException.class, () -> new AttemptIdentity(node, 1, id, 0, 0));
    }

    @Test
    void snapshotsCopyCountsAndValidateCounterOrdering() {
        var id = UUID.randomUUID();
        var counts = new EnumMap<CompletionRejection, Long>(CompletionRejection.class);
        counts.put(CompletionRejection.WRONG_RUN, 1L);
        var snapshot = new RunIdentitySnapshot(id, 2, 3, 0, Optional.empty(), counts);
        counts.clear();
        assertEquals(1, snapshot.rejected(CompletionRejection.WRONG_RUN));
        assertEquals(0, snapshot.rejected(CompletionRejection.TERMINAL));
        assertThrows(UnsupportedOperationException.class, () -> snapshot.rejections().clear());
        assertThrows(NullPointerException.class, () -> snapshot.rejected(null));
        assertThrows(
                IllegalArgumentException.class,
                () -> new RunIdentitySnapshot(id, -1, 0, 0, Optional.empty(), Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new RunIdentitySnapshot(id, 2, 1, 0, Optional.empty(), Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new RunIdentitySnapshot(id, 0, 0, -1, Optional.empty(), Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RunIdentitySnapshot(
                                id,
                                0,
                                0,
                                0,
                                Optional.empty(),
                                Map.of(CompletionRejection.TERMINAL, -1L)));
        assertThrows(NullPointerException.class, () -> RunIdentitySnapshot.empty(null));
        assertThrows(
                NullPointerException.class,
                () -> new RunIdentitySnapshot(id, 0, 0, 0, null, Map.of()));
        assertThrows(
                NullPointerException.class,
                () -> new RunIdentitySnapshot(id, 0, 0, 0, Optional.empty(), null));
        assertEquals(0, RunIdentitySnapshot.empty(id).revision());
    }

    @Test
    void legacyHandlesAndContextsRemainExplicitlyWithoutExecutionIdentity() {
        UUID run = UUID.randomUUID();
        var handle = new JobHandle(run, new CompletableFuture<>(), () -> false);
        assertTrue(handle.identitySnapshot().isEmpty());
        assertTrue(
                new MerakTaskContext(run, "node", Values.empty(), Map.of(), () -> false)
                        .attemptIdentity()
                        .isEmpty());
        assertThrows(
                NullPointerException.class,
                () -> new JobHandle(run, new CompletableFuture<>(), () -> false, null));
        var invalid = new JobHandle(run, new CompletableFuture<>(), () -> false, () -> null);
        assertThrows(NullPointerException.class, invalid::identitySnapshot);
        assertThrows(
                NullPointerException.class,
                () ->
                        new MerakTaskContext(
                                (AttemptIdentity) null, Values.empty(), Map.of(), () -> false));
    }
}
