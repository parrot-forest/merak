package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TerminalStateIntegrityTest {
    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(Map<String, Object> data, String key) {
        return (Map<String, Object>) data.get(key);
    }

    private static Object mutable(Object raw) {
        if (raw instanceof Map<?, ?> map) {
            var copy = new LinkedHashMap<String, Object>();
            map.forEach((key, value) -> copy.put((String) key, mutable(value)));
            return copy;
        }
        if (raw instanceof List<?> list) {
            var copy = new ArrayList<>();
            list.forEach(item -> copy.add(mutable(item)));
            return copy;
        }
        return raw;
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "terminalResult",
                "coordinator",
                "runState",
                "graph",
                "newKey",
                "removedKey",
                "stateRevision",
                "expectedStateRevision",
                "oldAudit",
                "journalCounter",
                "auditPayload",
                "auditRevision",
                "auditType",
                "received",
                "noOutbox"
            })
    @SuppressWarnings("unchecked")
    void terminalReconciliationCannotMutateExecutionOrOldAudit(String mode) throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new TerminalTaskStateTest.Store();
                var engine =
                        MerakEngine.createAndStart(
                                TerminalTaskStateTest.CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(TerminalTaskStateTest.job(graphs, false))
                            .toCompletableFuture()
                            .get();
            handle.await();
            var before = store.load(handle.id()).orElseThrow();
            var events = store.pendingEvents(handle.id(), 0, 128);
            store.captureOnly.set(true);
            assertFalse(
                    engine.terminalTaskState(handle.id(), 1)
                            .compareAndSet(TerminalTaskStateTest.KEY, 1, Values.of("spent", 5L))
                            .toCompletableFuture()
                            .get()
                            .applied());
            store.captureOnly.set(false);
            var valid = store.last.get();
            var commit = valid.commit();
            var next = commit.next();
            var document = (Map<String, Object>) mutable(next.checkpoint().asMap());
            var owner = object(document, "owner");
            var states = object(owner, "taskStates");
            var journal = object(owner, "journal");
            var outbox = new ArrayList<>(commit.outbox());
            var received = new LinkedHashSet<UUID>();
            long stateRevision = 1;
            var graph = next.graph();
            var runState = next.state();
            switch (mode) {
                case "terminalResult" ->
                        document.put("terminal", List.of(Map.of("forged", "success")));
                case "coordinator" -> owner.put("controls", List.of("forged"));
                case "runState" -> runState = RunState.FAILED;
                case "graph" ->
                        graph = new GraphReference("other", "1", 1, "b".repeat(64), "handlers.1");
                case "newKey" -> states.put("other", Map.of("revision", 1L, "data", Map.of()));
                case "removedKey" -> states.remove(TerminalTaskStateTest.KEY);
                case "stateRevision" ->
                        object(states, TerminalTaskStateTest.KEY).put("revision", 3L);
                case "expectedStateRevision" -> stateRevision = 2;
                case "oldAudit" ->
                        ((Map<String, Object>) ((List<?>) journal.get("events")).get(0))
                                .put("state", "forged");
                case "journalCounter" -> journal.put("historyDrops", 999L);
                case "auditPayload", "auditRevision", "auditType" -> {
                    var event = outbox.get(0);
                    var data = new LinkedHashMap<>(event.metadata().asMap());
                    if (mode.equals("auditPayload")) data.put("private_payload", "secret");
                    else if (mode.equals("auditRevision")) data.put("revision", Long.MAX_VALUE);
                    else data.put("state", "RUN_RESTARTED");
                    outbox.set(
                            0,
                            new StoredEvent(
                                    event.eventId(),
                                    event.runId(),
                                    event.sequence(),
                                    event.revision(),
                                    event.type(),
                                    Values.copyOf(data)));
                }
                case "received" -> received.add(UUID.randomUUID());
                case "noOutbox" -> outbox.clear();
                default -> throw new AssertionError(mode);
            }
            var altered =
                    new StoredRun(
                            next.runId(),
                            next.revision(),
                            next.ownerEpoch(),
                            graph,
                            next.codec(),
                            next.createdAt(),
                            next.deadline(),
                            runState,
                            next.suspended(),
                            Values.copyOf(document));
            long expected = stateRevision;
            var error =
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    store.delegate.reconcile(
                                            new StateReconciliation(
                                                    new StoreCommit(
                                                            commit.expectedRevision(),
                                                            altered,
                                                            outbox,
                                                            received),
                                                    valid.key(),
                                                    expected)));
            assertFalse(error.toString().contains("secret"));
            assertEquals(before, store.load(handle.id()).orElseThrow());
            assertEquals(events, store.pendingEvents(handle.id(), 0, 128));
        }
    }
}
