package merak.store;

import merak.api.*;
import merak.graph.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.reflect.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class JdbcRunStoreTest {
    private static JdbcDataSource source() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=5000");
        return source;
    }

    private static StoredRun initial() {
        return initial(Values.empty());
    }

    private static StoredRun initial(Values values) {
        var created = Instant.parse("2026-11-29T03:00:00.123456789Z");
        return new StoredRun(
                UUID.randomUUID(),
                0,
                1,
                new GraphReference("graph", "1", 1, "a".repeat(64), "handler.1"),
                new TaskReference("merak.checkpoint", "1"),
                created,
                Optional.of(created.plusSeconds(60)),
                RunState.RUNNING,
                false,
                values);
    }

    private static StoredRun next(StoredRun current, Values checkpoint) {
        return next(
                current,
                current.revision() + 1,
                current.ownerEpoch(),
                RunState.RUNNING,
                false,
                checkpoint);
    }

    private static StoredRun next(
            StoredRun current,
            long revision,
            long epoch,
            RunState state,
            boolean suspended,
            Values values) {
        return new StoredRun(
                current.runId(),
                revision,
                epoch,
                current.graph(),
                current.codec(),
                current.createdAt(),
                current.deadline(),
                state,
                suspended,
                values);
    }

    private static StoredEvent event(StoredRun current, long sequence) {
        return new StoredEvent(
                UUID.randomUUID(),
                current.runId(),
                sequence,
                current.revision(),
                "STATE_CHANGED",
                Values.of("revision", current.revision()));
    }

    private static StoreCommit commit(StoredRun current, StoredEvent... events) {
        return new StoreCommit(current.revision() - 1, current, List.of(events), Set.of());
    }

    private static StoreLimits limits(int events, int ids, int page) {
        return new StoreLimits(4096, 2048, 8192, 2, events, ids, page, 2);
    }

    private static JdbcRunStore open(DataSource source) {
        var store = new JdbcRunStore(source);
        store.initialize();
        return store;
    }

    @Test
    void knownCorruptingH2VersionIsRejectedBeforeAnySchemaStatement() throws Exception {
        var statements = new AtomicInteger();
        var source = source();
        var unsafe =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            if (method.getName().equals("prepareStatement"))
                                                statements.incrementAndGet();
                                            if (method.getName().equals("getMetaData")) {
                                                var metadata = connection.getMetaData();
                                                return Proxy.newProxyInstance(
                                                        getClass().getClassLoader(),
                                                        new Class<?>[] {DatabaseMetaData.class},
                                                        (proxy, call, parameters) ->
                                                                call.getName()
                                                                                .equals(
                                                                                        "getDatabaseProductVersion")
                                                                        ? "2.3.232 (2024-08-11)"
                                                                        : invoke(
                                                                                metadata,
                                                                                call,
                                                                                parameters));
                                            }
                                            return invoke(connection, method, args);
                                        }),
                        new AtomicInteger());
        try (var store = new JdbcRunStore(unsafe)) {
            var failure = assertThrows(RunStoreException.class, store::initialize);
            assertEquals(RunStoreException.Code.UNSUPPORTED_DATABASE_VERSION, failure.code());
            assertNull(failure.getCause());
            assertEquals(0, statements.get());
            assertThrows(IllegalStateException.class, () -> store.load(UUID.randomUUID()));
        }
        try (var connection = source.getConnection();
                var tables = connection.getMetaData().getTables(null, null, "MERAK_RUN", null)) {
            assertFalse(tables.next());
        }
    }

    @Test
    void initialCommitAtomicallyCreatesStateOutboxAndDeduplicationAndNeverOverwritesExistingRun() {
        try (var store = open(source())) {
            var initial = initial(Values.of("saved", 7));
            var event = event(initial, 3);
            var received = UUID.randomUUID();
            var transaction = StoreCommit.initial(initial, List.of(event), Set.of(received));
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(transaction));
            assertEquals(initial, store.load(initial.runId()).orElseThrow());
            assertEquals(List.of(event), store.pendingEvents(initial.runId(), 0, 128));
            assertTrue(store.hasReceived(initial.runId(), received));
            assertEquals(RunStore.WriteResult.CONFLICT, store.commit(transaction));
            assertFalse(store.create(initial));
            var successor = next(initial, Values.of("saved", 42));
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(commit(successor)));
            assertEquals(successor, store.load(initial.runId()).orElseThrow());
            var terminal = initial();
            terminal = next(terminal, 0, 1, RunState.CANCELLED, false, Values.empty());
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    store.commit(
                            StoreCommit.initial(terminal, List.of(event(terminal, 1)), Set.of())));
            assertTrue(store.claim(terminal.runId(), 0, 1).isEmpty());
        }
    }

    @Test
    void initialCommitCapacityFailureRollsBackNewRunAsWellAsItsEvents() {
        var source = source();
        var limits = new StoreLimits(4096, 2048, 8192, 2, 2, 1, 2, 2);
        try (var store = new JdbcRunStore(source, limits)) {
            store.initialize();
            var initial = initial();
            var event = event(initial, 1);
            var input = UUID.randomUUID();
            assertThrows(
                    RunStoreException.class,
                    () ->
                            store.commit(
                                    StoreCommit.initial(initial, List.of(event), Set.of(input))));
            assertTrue(store.load(initial.runId()).isEmpty());
            assertFalse(store.hasReceived(initial.runId(), input));
            assertTrue(store.pendingEvents(initial.runId(), 0, 1).isEmpty());
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    store.commit(StoreCommit.initial(initial, List.of(event), Set.of())));
            assertEquals(initial, store.load(initial.runId()).orElseThrow());
        }
    }

    @Test
    void competingInitialTransactionsHaveExactlyOneWholeWinner() throws Exception {
        var source = source();
        var initial = initial();
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(8);
        try (var first = open(source);
                var second = open(source)) {
            var results = new ArrayList<Future<RunStore.WriteResult>>();
            var events = new ArrayList<StoredEvent>();
            for (int i = 0; i < 16; i++) {
                var event = event(initial, 1);
                events.add(event);
                var store = i % 2 == 0 ? first : second;
                results.add(
                        executor.submit(
                                () -> {
                                    start.await();
                                    return store.commit(
                                            StoreCommit.initial(
                                                    initial,
                                                    List.of(event),
                                                    Set.of(event.eventId())));
                                }));
            }
            start.countDown();
            int winners = 0;
            StoredEvent winner = null;
            for (int i = 0; i < results.size(); i++) {
                var result = results.get(i).get(8, TimeUnit.SECONDS);
                if (result == RunStore.WriteResult.APPLIED) {
                    winners++;
                    winner = events.get(i);
                } else assertEquals(RunStore.WriteResult.CONFLICT, result);
            }
            assertEquals(1, winners);
            assertEquals(List.of(winner), first.pendingEvents(initial.runId(), 0, 10));
            for (var event : events)
                assertEquals(
                        event.equals(winner), first.hasReceived(initial.runId(), event.eventId()));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void lifecycleIsExplicitAndClosingDoesNotCloseTheBorrowedDataSource() throws Exception {
        var source = source();
        var store = new JdbcRunStore(source);
        var initial = initial();
        assertThrows(IllegalStateException.class, () -> store.load(initial.runId()));
        store.initialize();
        store.initialize();
        assertTrue(store.create(initial));
        assertFalse(store.create(initial));
        assertEquals(initial, store.load(initial.runId()).orElseThrow());
        assertTrue(store.load(UUID.randomUUID()).isEmpty());
        store.close();
        store.close();
        assertThrows(IllegalStateException.class, store::initialize);
        assertThrows(IllegalStateException.class, () -> store.load(initial.runId()));
        try (var connection = source.getConnection()) {
            assertTrue(connection.isValid(1));
        }
        try (var reopened = open(source)) {
            assertEquals(initial, reopened.load(initial.runId()).orElseThrow());
        }
    }

    @Test
    void stateOutboxAndReceivedEventAreAtomicAndPreserveNumericTypes() {
        var source = source();
        var original = new ArrayList<>(List.of("frozen"));
        var initial =
                initial(
                        Values.copyOf(
                                Map.of(
                                        "list",
                                        original,
                                        "long",
                                        4L,
                                        "decimal",
                                        new BigDecimal("0.0100"))));
        original.add("late");
        try (var store = open(source)) {
            assertTrue(store.create(initial));
            var next = next(initial, Values.of("counter", 42));
            var event = event(next, 5);
            var received = UUID.randomUUID();
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    store.commit(new StoreCommit(0, next, List.of(event), Set.of(received))));
            assertEquals(next, store.load(initial.runId()).orElseThrow());
            assertEquals(List.of(event), store.pendingEvents(initial.runId(), 0, 10));
            assertTrue(store.hasReceived(initial.runId(), received));
            assertFalse(store.hasReceived(UUID.randomUUID(), received));
            assertFalse(store.hasReceived(initial.runId(), event.eventId()));
            assertEquals(RunStore.WriteResult.CONFLICT, store.commit(commit(next, event)));
            assertEquals(1, store.pendingEvents(initial.runId(), 0, 10).size());
        }
        try (var reopened = open(source)) {
            assertTrue(reopened.hasReceived(initial.runId(), reopenedId(source)));
        }
    }

    private static UUID reopenedId(DataSource source) {
        try (var connection = source.getConnection();
                var query =
                        connection.prepareStatement(
                                "SELECT event_id FROM merak_received WHERE direction=0");
                var rows = query.executeQuery()) {
            assertTrue(rows.next());
            return UUID.fromString(rows.getString(1));
        } catch (SQLException failure) {
            throw new AssertionError(failure);
        }
    }

    @Test
    void concurrentCommitsAcrossStoreInstancesHaveExactlyOneWinner() throws Exception {
        var source = source();
        var racers = Executors.newFixedThreadPool(8);
        var initial = initial();
        try (var first = open(source);
                var second = open(source)) {
            first.create(initial);
            var start = new CountDownLatch(1);
            var results = new ArrayList<Future<RunStore.WriteResult>>();
            for (int i = 0; i < 32; i++) {
                int index = i;
                results.add(
                        racers.submit(
                                () -> {
                                    await(start);
                                    return (index % 2 == 0 ? first : second)
                                            .commit(
                                                    commit(
                                                            next(
                                                                    initial,
                                                                    Values.of("winner", index))));
                                }));
            }
            start.countDown();
            int applied = 0;
            for (var result : results)
                if (result.get(10, TimeUnit.SECONDS) == RunStore.WriteResult.APPLIED) applied++;
            assertEquals(1, applied);
            assertEquals(1, first.load(initial.runId()).orElseThrow().revision());
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentTakeoverAdvancesEpochAndRejectsOldOwnerEvenWithNewestRevision()
            throws Exception {
        var source = source();
        var racers = Executors.newFixedThreadPool(8);
        var initial = initial();
        try (var first = open(source);
                var second = open(source)) {
            first.create(initial);
            var start = new CountDownLatch(1);
            var results = new ArrayList<Future<Optional<StoredRun>>>();
            for (int i = 0; i < 32; i++) {
                int index = i;
                results.add(
                        racers.submit(
                                () -> {
                                    await(start);
                                    return (index % 2 == 0 ? first : second)
                                            .claim(initial.runId(), 0, 1);
                                }));
            }
            start.countDown();
            int winners = 0;
            for (var result : results) if (result.get(10, TimeUnit.SECONDS).isPresent()) winners++;
            assertEquals(1, winners);
            var claimed = first.load(initial.runId()).orElseThrow();
            assertEquals(1, claimed.revision());
            assertEquals(2, claimed.ownerEpoch());
            assertEquals(initial.deadline(), claimed.deadline());
            var stale = next(claimed, 2, 1, RunState.RUNNING, false, Values.empty());
            assertEquals(RunStore.WriteResult.CONFLICT, first.commit(commit(stale)));
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    second.commit(commit(next(claimed, Values.of("accepted", true)))));
            assertTrue(first.claim(UUID.randomUUID(), 0, 1).isEmpty());
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void duplicatesAtCapacityDoNotConsumeStateAndOutboxPruningDoesNotForgetEventIds() {
        var source = source();
        var initial = initial();
        try (var store = new JdbcRunStore(source, limits(2, 3, 1))) {
            store.initialize();
            store.create(initial);
            var one = next(initial, Values.of("step", 1));
            var first = event(one, 1);
            var inbound = UUID.randomUUID();
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    store.commit(new StoreCommit(0, one, List.of(first), Set.of(inbound))));
            var two = next(one, Values.of("step", 2));
            var second = event(two, 2);
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(commit(two, second)));
            var three = next(two, Values.of("step", 3));
            var unseen = event(three, 3);
            assertEquals(
                    RunStore.WriteResult.DUPLICATE_EVENT,
                    store.commit(new StoreCommit(2, three, List.of(), Set.of(inbound))));
            assertEquals(
                    RunStoreException.Code.LIMIT_EXCEEDED,
                    assertThrows(RunStoreException.class, () -> store.commit(commit(three, unseen)))
                            .code());
            assertTrue(store.acknowledge(initial.runId(), 1, first.eventId()));
            assertFalse(store.acknowledge(initial.runId(), 1, first.eventId()));
            assertEquals(1, store.pruneAcknowledged(initial.runId(), 1, 2, 1));
            assertEquals(List.of(second), store.pendingEvents(initial.runId(), 0, 1));
            var reused =
                    new StoredEvent(first.eventId(), initial.runId(), 3, 3, "NEW", Values.empty());
            assertEquals(RunStore.WriteResult.DUPLICATE_EVENT, store.commit(commit(three, reused)));
            assertTrue(store.hasReceived(initial.runId(), inbound));
            assertEquals(two, store.load(initial.runId()).orElseThrow());
        }
    }

    @Test
    void retainedOutboxQuotaReturnsAfterPruningButSequenceNeverMovesBackwards() {
        var source = source();
        var initial = initial();
        try (var store = new JdbcRunStore(source, limits(2, 20, 2))) {
            store.initialize();
            store.create(initial);
            var one = next(initial, Values.empty());
            var first = event(one, 1);
            var second = event(one, 4);
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(commit(one, first, second)));
            var two = next(one, Values.empty());
            assertThrows(RunStoreException.class, () -> store.commit(commit(two, event(two, 5))));
            assertEquals(0, store.pruneAcknowledged(initial.runId(), 1, 10, 2));
            assertTrue(store.acknowledge(initial.runId(), 1, first.eventId()));
            assertEquals(1, store.pruneAcknowledged(initial.runId(), 1, 4, 2));
            assertThrows(
                    IllegalArgumentException.class, () -> store.commit(commit(two, event(two, 3))));
            var nextEvent = event(two, 5);
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(commit(two, nextEvent)));
            assertEquals(List.of(second, nextEvent), store.pendingEvents(initial.runId(), 1, 2));
            assertEquals(List.of(nextEvent), store.pendingEvents(initial.runId(), 4, 2));
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> store.pendingEvents(initial.runId(), 0, 2).clear());
        }
    }

    @Test
    void staleOwnerCannotAcknowledgeOrPruneNewOwnersEvents() {
        var source = source();
        var initial = initial();
        try (var store = open(source)) {
            store.create(initial);
            var one = next(initial, Values.empty());
            var event = event(one, 1);
            store.commit(commit(one, event));
            var claimed = store.claim(initial.runId(), 1, 1).orElseThrow();
            assertFalse(store.acknowledge(initial.runId(), 1, event.eventId()));
            assertEquals(0, store.pruneAcknowledged(initial.runId(), 1, 10, 1));
            assertTrue(store.acknowledge(initial.runId(), claimed.ownerEpoch(), event.eventId()));
            assertEquals(1, store.pruneAcknowledged(initial.runId(), claimed.ownerEpoch(), 10, 1));
            assertEquals(claimed, store.load(initial.runId()).orElseThrow());
        }
    }

    @Test
    void outboxPageAlsoStopsAtByteBudgetAndContinuesWithExclusiveSequenceCursor() {
        var source = source();
        var initial = initial();
        var bounds = new StoreLimits(4096, 2048, 4096, 2, 10, 10, 4, 2);
        try (var store = new JdbcRunStore(source, bounds)) {
            store.initialize();
            store.create(initial);
            var all = new ArrayList<StoredEvent>();
            var current = initial;
            for (int batch = 0; batch < 2; batch++) {
                var next = next(current, Values.empty());
                var events = new ArrayList<StoredEvent>();
                for (int i = 1; i <= 2; i++)
                    events.add(
                            new StoredEvent(
                                    UUID.randomUUID(),
                                    initial.runId(),
                                    batch * 2L + i,
                                    next.revision(),
                                    "BODY",
                                    Values.of("body", "x".repeat(1500))));
                assertEquals(
                        RunStore.WriteResult.APPLIED,
                        store.commit(new StoreCommit(current.revision(), next, events, Set.of())));
                all.addAll(events);
                current = next;
            }
            var first = store.pendingEvents(initial.runId(), 0, 4);
            assertEquals(all.subList(0, 2), first);
            assertEquals(
                    all.subList(2, 4),
                    store.pendingEvents(
                            initial.runId(), first.get(first.size() - 1).sequence(), 4));
        }
    }

    @Test
    void immutableGraphCodecAndAbsoluteDeadlineCannotBeChangedByACommit() {
        var source = source();
        var initial = initial();
        try (var store = open(source)) {
            store.create(initial);
            var normal = next(initial, Values.empty());
            var changed =
                    List.of(
                            new StoredRun(
                                    normal.runId(),
                                    1,
                                    1,
                                    new GraphReference(
                                            "different", "1", 1, "a".repeat(64), "handler.1"),
                                    normal.codec(),
                                    normal.createdAt(),
                                    normal.deadline(),
                                    normal.state(),
                                    false,
                                    normal.checkpoint()),
                            new StoredRun(
                                    normal.runId(),
                                    1,
                                    1,
                                    normal.graph(),
                                    new TaskReference("codec", "2"),
                                    normal.createdAt(),
                                    normal.deadline(),
                                    normal.state(),
                                    false,
                                    normal.checkpoint()),
                            new StoredRun(
                                    normal.runId(),
                                    1,
                                    1,
                                    normal.graph(),
                                    normal.codec(),
                                    normal.createdAt().plusNanos(1),
                                    normal.deadline(),
                                    normal.state(),
                                    false,
                                    normal.checkpoint()),
                            new StoredRun(
                                    normal.runId(),
                                    1,
                                    1,
                                    normal.graph(),
                                    normal.codec(),
                                    normal.createdAt(),
                                    Optional.of(normal.deadline().orElseThrow().plusSeconds(1)),
                                    normal.state(),
                                    false,
                                    normal.checkpoint()));
            for (var candidate : changed)
                assertThrows(
                        IllegalArgumentException.class,
                        () -> store.commit(commit(candidate, event(candidate, 1))));
            assertEquals(initial, store.load(initial.runId()).orElseThrow());
            assertTrue(store.pendingEvents(initial.runId(), 0, 1).isEmpty());
        }
    }

    @Test
    void suspendedStateAndTerminalStateArePreservedAndTerminalCannotBeTakenOverOrRewritten() {
        var source = source();
        var initial = initial();
        try (var store = open(source)) {
            store.create(initial);
            var suspended = next(initial, 1, 1, RunState.WAITING, true, Values.of("wait", "fixed"));
            store.commit(commit(suspended));
            var claimed = store.claim(initial.runId(), 1, 1).orElseThrow();
            assertTrue(claimed.suspended());
            assertEquals(suspended.checkpoint(), claimed.checkpoint());
            var terminal = next(claimed, 3, 2, RunState.SUCCEEDED, false, Values.of("answer", 42));
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(commit(terminal)));
            assertTrue(store.claim(initial.runId(), 3, 2).isEmpty());
            assertEquals(
                    RunStore.WriteResult.CONFLICT,
                    store.commit(commit(next(terminal, Values.of("answer", 99)))));
            assertEquals(terminal, store.load(initial.runId()).orElseThrow());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"checkpoint", "event", "batch", "transaction"})
    void oversizedWritesAreRejectedBeforeObtainingAnyConnection(String kind) {
        var source = source();
        var initial = initial();
        var connections = new AtomicInteger();
        var counting = dataSource(source, connection -> connection, connections);
        var bounds =
                new StoreLimits(
                        4096,
                        kind.equals("event") ? 128 : 2048,
                        kind.equals("transaction") ? 4096 : 8192,
                        2,
                        20,
                        20,
                        2,
                        2);
        try (var store = new JdbcRunStore(counting, bounds)) {
            store.initialize();
            store.create(initial);
            connections.set(0);
            var one =
                    next(
                            initial,
                            Values.of(
                                    "body",
                                    kind.equals("checkpoint") || kind.equals("transaction")
                                            ? "x".repeat(3000)
                                            : ""));
            if (kind.equals("checkpoint")) one = next(initial, Values.of("body", "x".repeat(8000)));
            var candidate = one;
            var event =
                    new StoredEvent(
                            UUID.randomUUID(),
                            initial.runId(),
                            1,
                            1,
                            "VALUE",
                            Values.of("body", "x".repeat(1500)));
            var batch =
                    kind.equals("batch")
                            ? List.of(event, event(candidate, 2), event(candidate, 3))
                            : List.of(event);
            var failure =
                    assertThrows(
                            RunStoreException.class,
                            () -> store.commit(new StoreCommit(0, candidate, batch, Set.of())));
            assertEquals(RunStoreException.Code.LIMIT_EXCEEDED, failure.code());
            assertEquals(0, connections.get());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "before_update",
                "before_commit",
                "after_commit",
                "after_close",
                "rollback_failure"
            })
    void driverFailuresNeverLeakSecretsAndUnknownCommitResultsRequireReload(String mode) {
        var source = source();
        var initial = initial();
        try (var initialStore = open(source)) {
            initialStore.create(initial);
        }
        var armed = new AtomicBoolean(false);
        var commits = new AtomicInteger();
        var faulty =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            if (armed.get() && method.getName().equals("commit")) {
                                                commits.incrementAndGet();
                                                if (mode.equals("after_commit")) {
                                                    invoke(connection, method, args);
                                                    throw new SQLException(
                                                            "private_connection_credential",
                                                            "08006");
                                                }
                                                if (!mode.equals("before_update")
                                                        && !mode.equals("after_close"))
                                                    throw new SQLException(
                                                            "private_connection_credential",
                                                            "08006");
                                            }
                                            if (armed.get()
                                                    && mode.equals("after_close")
                                                    && method.getName().equals("close")) {
                                                invoke(connection, method, args);
                                                throw new SQLException(
                                                        "private_close_credential", "08006");
                                            }
                                            if (armed.get()
                                                    && mode.equals("rollback_failure")
                                                    && method.getName().equals("rollback"))
                                                throw new SQLException(
                                                        "private_rollback_credential", "08006");
                                            Object value = invoke(connection, method, args);
                                            if (method.getName().equals("prepareStatement")
                                                    && mode.equals("before_update")
                                                    && ((String) args[0])
                                                            .startsWith(
                                                                    "UPDATE merak_run SET revision=?")) {
                                                var target = (PreparedStatement) value;
                                                return Proxy.newProxyInstance(
                                                        getClass().getClassLoader(),
                                                        new Class<?>[] {PreparedStatement.class},
                                                        (proxy, operation, parameters) -> {
                                                            if (operation
                                                                    .getName()
                                                                    .equals("executeUpdate"))
                                                                throw new SQLException(
                                                                        "private_statement_body",
                                                                        "08006");
                                                            return invoke(
                                                                    target, operation, parameters);
                                                        });
                                            }
                                            return value;
                                        }),
                        new AtomicInteger());
        try (var store = open(faulty)) {
            armed.set(true);
            var next = next(initial, Values.of("answer", 42));
            var event = event(next, 1);
            var inbound = UUID.randomUUID();
            var failure =
                    assertThrows(
                            RunStoreException.class,
                            () ->
                                    store.commit(
                                            new StoreCommit(
                                                    0, next, List.of(event), Set.of(inbound))));
            assertEquals(RunStoreException.Code.UNAVAILABLE, failure.code());
            assertEquals(Optional.of("08006"), failure.sqlState());
            assertFalse(failure.toString().contains("private"));
            assertNull(failure.getCause());
            assertEquals(0, failure.getSuppressed().length);
            armed.set(false);
            try (var checked = open(source)) {
                boolean committed = mode.equals("after_commit") || mode.equals("after_close");
                assertEquals(
                        committed ? next : initial, checked.load(initial.runId()).orElseThrow());
                assertEquals(committed, checked.hasReceived(initial.runId(), inbound));
                assertEquals(
                        committed ? 1 : 0, checked.pendingEvents(initial.runId(), 0, 1).size());
                if (committed)
                    assertEquals(
                            RunStore.WriteResult.CONFLICT, checked.commit(commit(next, event)));
            }
            assertTrue(commits.get() <= 1);
        }
    }

    @Test
    void failedConnectionCloseDuringInitializationDoesNotMarkStoreReady() {
        var source = source();
        var failClose = new AtomicBoolean(true);
        var faulty =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            Object result = invoke(connection, method, args);
                                            if (method.getName().equals("close") && failClose.get())
                                                throw new SQLException(
                                                        "private_pool_error", "08006");
                                            return result;
                                        }),
                        new AtomicInteger());
        try (var store = new JdbcRunStore(faulty)) {
            assertEquals(
                    RunStoreException.Code.UNAVAILABLE,
                    assertThrows(RunStoreException.class, store::initialize).code());
            assertThrows(IllegalStateException.class, () -> store.create(initial()));
            failClose.set(false);
            store.initialize();
            assertTrue(store.create(initial()));
        }
    }

    @Test
    void connectionUnavailableAndUnsupportedDatabaseHaveSanitizedErrors() {
        var source = source();
        var unavailable =
                (DataSource)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, args) -> {
                                    throw new SQLException("private_password", "08001");
                                });
        assertEquals(
                RunStoreException.Code.UNAVAILABLE,
                assertThrows(
                                RunStoreException.class,
                                () -> new JdbcRunStore(unavailable).initialize())
                        .code());
        var unsupported =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            if (method.getName().equals("getMetaData")) {
                                                var metadata = connection.getMetaData();
                                                return Proxy.newProxyInstance(
                                                        getClass().getClassLoader(),
                                                        new Class<?>[] {DatabaseMetaData.class},
                                                        (proxy, operation, parameters) ->
                                                                operation
                                                                                .getName()
                                                                                .equals(
                                                                                        "getDatabaseProductName")
                                                                        ? "UnsupportedDB"
                                                                        : invoke(
                                                                                metadata,
                                                                                operation,
                                                                                parameters));
                                            }
                                            return invoke(connection, method, args);
                                        }),
                        new AtomicInteger());
        assertEquals(
                RunStoreException.Code.UNSUPPORTED_DATABASE,
                assertThrows(
                                RunStoreException.class,
                                () -> new JdbcRunStore(unsupported).initialize())
                        .code());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "version",
                "table",
                "primary_key",
                "unique_sequence",
                "pending_index",
                "column_type",
                "nullable",
                "length"
            })
    void unsupportedOrIncompleteSchemasFailBeforeAcceptingWrites(String kind) throws Exception {
        var source = source();
        try (var store = open(source)) {
            store.create(initial());
        }
        try (var connection = source.getConnection();
                var sql = connection.createStatement()) {
            switch (kind) {
                case "version" -> sql.execute("UPDATE merak_schema SET format_version=99");
                case "table" -> sql.execute("DROP TABLE merak_received");
                case "column_type" ->
                        sql.execute("ALTER TABLE merak_run ALTER COLUMN event_count BIGINT");
                case "nullable" ->
                        sql.execute(
                                "ALTER TABLE merak_outbox ALTER COLUMN event_type DROP NOT NULL");
                case "length" ->
                        sql.execute("ALTER TABLE merak_outbox ALTER COLUMN event_type VARCHAR(8)");
                case "primary_key" -> {
                    sql.execute("ALTER TABLE merak_received DROP PRIMARY KEY");
                }
                case "unique_sequence" ->
                        sql.execute(
                                "ALTER TABLE merak_outbox DROP CONSTRAINT merak_outbox_sequence");
                case "pending_index" ->
                        sql.execute(
                                "ALTER TABLE merak_outbox DROP CONSTRAINT merak_outbox_pending");
                default -> fail(kind);
            }
        }
        var broken = new JdbcRunStore(source);
        assertEquals(
                RunStoreException.Code.INCOMPATIBLE_SCHEMA,
                assertThrows(RunStoreException.class, broken::initialize).code());
        assertThrows(IllegalStateException.class, () -> broken.create(initial()));
        broken.close();
    }

    @Test
    void oldSchemaIsRejectedBeforeAnySchemaOrDataWrite() throws Exception {
        var source = source();
        try (var store = open(source)) {
            store.create(initial());
        }
        try (var connection = source.getConnection();
                var statement = connection.createStatement()) {
            statement.execute("UPDATE merak_schema SET format_version=1");
        }
        var attemptedWrites = new AtomicInteger();
        var inspected =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            if (method.getName().equals("prepareStatement")
                                                    && !((String) args[0])
                                                            .stripLeading()
                                                            .startsWith("SELECT ")) {
                                                attemptedWrites.incrementAndGet();
                                                throw new AssertionError(
                                                        "Unsupported schema must remain unchanged");
                                            }
                                            return invoke(connection, method, args);
                                        }),
                        new AtomicInteger());
        try (var unsupported = new JdbcRunStore(inspected)) {
            assertEquals(
                    RunStoreException.Code.INCOMPATIBLE_SCHEMA,
                    assertThrows(RunStoreException.class, unsupported::initialize).code());
            assertEquals(0, attemptedWrites.get());
        }
    }

    @Test
    void visibleUnpublishedHeaderWaitsForConstraintPublication() throws Exception {
        var source = source();
        try (var connection = source.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE merak_schema (singleton INTEGER PRIMARY KEY CHECK(singleton=1), format_version INTEGER NOT NULL)");
        }
        var published = new AtomicBoolean();
        var barriers = new AtomicInteger();
        var inspected =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            Object result = invoke(connection, method, args);
                                            if (method.getName().equals("getMetaData")) {
                                                var metadata = (DatabaseMetaData) result;
                                                return Proxy.newProxyInstance(
                                                        getClass().getClassLoader(),
                                                        new Class<?>[] {DatabaseMetaData.class},
                                                        (proxy, operation, values) -> {
                                                            Object answer =
                                                                    invoke(
                                                                            metadata, operation,
                                                                            values);
                                                            if (!operation
                                                                            .getName()
                                                                            .equals(
                                                                                    "getPrimaryKeys")
                                                                    || !"MERAK_SCHEMA"
                                                                            .equals(values[2]))
                                                                return answer;
                                                            var keys = (ResultSet) answer;
                                                            return Proxy.newProxyInstance(
                                                                    getClass().getClassLoader(),
                                                                    new Class<?>[] {
                                                                        ResultSet.class
                                                                    },
                                                                    (rowProxy,
                                                                            rowOperation,
                                                                            rowValues) -> {
                                                                        if (rowOperation
                                                                                        .getName()
                                                                                        .equals(
                                                                                                "next")
                                                                                && !published.get())
                                                                            return false;
                                                                        return invoke(
                                                                                keys,
                                                                                rowOperation,
                                                                                rowValues);
                                                                    });
                                                        });
                                            }
                                            if (method.getName().equals("prepareStatement")
                                                    && ((String) args[0])
                                                            .startsWith(
                                                                    "CREATE TABLE IF NOT EXISTS merak_schema")) {
                                                var statement = (PreparedStatement) result;
                                                return Proxy.newProxyInstance(
                                                        getClass().getClassLoader(),
                                                        new Class<?>[] {PreparedStatement.class},
                                                        (proxy, operation, values) -> {
                                                            Object answer =
                                                                    invoke(
                                                                            statement, operation,
                                                                            values);
                                                            if (operation
                                                                    .getName()
                                                                    .equals("execute")) {
                                                                barriers.incrementAndGet();
                                                                published.set(true);
                                                            }
                                                            return answer;
                                                        });
                                            }
                                            return result;
                                        }),
                        new AtomicInteger());
        try (var store = open(inspected)) {
            assertEquals(1, barriers.get());
            assertTrue(published.get());
            assertTrue(store.create(initial()));
        }
        try (var store = open(inspected)) {
            assertEquals(1, barriers.get(), "Published schema must not issue a bootstrap barrier");
            assertTrue(store.create(initial()));
        }
    }

    @Test
    void anUnpublishedHeaderWithoutItsPrimaryKeyIsRejectedWithoutRepair() throws Exception {
        var source = source();
        try (var connection = source.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE merak_schema (singleton INTEGER NOT NULL, format_version INTEGER NOT NULL)");
        }
        try (var store = new JdbcRunStore(source)) {
            assertEquals(
                    RunStoreException.Code.INCOMPATIBLE_SCHEMA,
                    assertThrows(RunStoreException.class, store::initialize).code());
        }
        try (var connection = source.getConnection();
                var statement = connection.createStatement()) {
            try (var rows = statement.executeQuery("SELECT COUNT(*) FROM merak_schema")) {
                assertTrue(rows.next());
                assertEquals(0, rows.getInt(1));
            }
            try (var keys =
                    connection
                            .getMetaData()
                            .getPrimaryKeys(
                                    connection.getCatalog(),
                                    connection.getSchema(),
                                    "MERAK_SCHEMA")) {
                assertFalse(keys.next(), "Initialization must not repair an unknown header");
            }
            try (var tables =
                    connection
                            .getMetaData()
                            .getTables(
                                    connection.getCatalog(),
                                    connection.getSchema(),
                                    "MERAK_%",
                                    new String[] {"TABLE"})) {
                var names = new HashSet<String>();
                while (tables.next()) names.add(tables.getString("TABLE_NAME"));
                assertEquals(
                        Set.of("MERAK_SCHEMA"), names, "Reject before creating application tables");
            }
        }
    }

    @RepeatedTest(20)
    void concurrentInitializationOfOneDatabaseKeepsOneConsistentSchema() throws Exception {
        var source = source();
        var racers = Executors.newFixedThreadPool(4);
        var start = new CountDownLatch(1);
        var results = new ArrayList<Future<JdbcRunStore>>();
        var diagnostics = new ConcurrentLinkedQueue<String>();
        var inspected =
                dataSource(
                        source,
                        connection ->
                                connectionProxy(
                                        connection,
                                        (method, args) -> {
                                            Object result = invoke(connection, method, args);
                                            if (!method.getName().equals("prepareStatement"))
                                                return result;
                                            var statement = (PreparedStatement) result;
                                            String sql = (String) args[0];
                                            return Proxy.newProxyInstance(
                                                    getClass().getClassLoader(),
                                                    new Class<?>[] {PreparedStatement.class},
                                                    (proxy, operation, values) -> {
                                                        try {
                                                            return invoke(
                                                                    statement, operation, values);
                                                        } catch (SQLException failure) {
                                                            diagnostics.add(
                                                                    "state="
                                                                            + failure.getSQLState()
                                                                            + ",code="
                                                                            + failure.getErrorCode()
                                                                            + ",statement="
                                                                            + sql);
                                                            throw failure;
                                                        }
                                                    });
                                        }),
                        new AtomicInteger());
        try {
            for (int i = 0; i < 8; i++) {
                var independentSource = new JdbcDataSource();
                independentSource.setURL(source.getURL());
                DataSource candidate = i % 2 == 0 ? inspected : independentSource;
                results.add(
                        racers.submit(
                                () -> {
                                    await(start);
                                    try {
                                        return open(candidate);
                                    } catch (RunStoreException failure) {
                                        throw new AssertionError(
                                                "Bootstrap diagnostics: " + diagnostics, failure);
                                    }
                                }));
            }
            start.countDown();
            for (var result : results)
                try (var store = result.get(10, TimeUnit.SECONDS)) {
                    assertTrue(store.create(initial()));
                }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"checksum", "type", "deadline", "oversized", "event"})
    void corruptedOrOversizedStoredDataFailsWithoutReplayingOrExposingTheBody(String kind)
            throws Exception {
        var source = source();
        var initial = initial();
        try (var store = new JdbcRunStore(source, limits(4, 20, 2))) {
            store.initialize();
            store.create(initial);
            var one = next(initial, Values.of("private_body", true));
            var event = event(one, 1);
            store.commit(commit(one, event));
            boolean outbox = kind.equals("event");
            String table = outbox ? "merak_outbox" : "merak_run";
            byte[] payload;
            try (var connection = source.getConnection();
                    var read = connection.createStatement();
                    var rows = read.executeQuery("SELECT payload FROM " + table)) {
                assertTrue(rows.next());
                payload = rows.getBytes(1);
            }
            if (kind.equals("oversized")) payload = new byte[8000];
            else if (kind.equals("type"))
                payload =
                        "[\"object\",[[\"private_body\",[\"java.lang.Runtime\",\"private_credential\"]]]]"
                                .getBytes(StandardCharsets.UTF_8);
            else if (kind.equals("deadline")) {
                var original = StoreEncoding.decode(payload, 4096);
                var altered = new LinkedHashMap<>(original.asMap());
                altered.put("deadline", List.of("private_credential"));
                payload = StoreEncoding.encode(Values.copyOf(altered), 4096);
            } else payload[0] = 'x';
            String hash =
                    HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
            try (var connection = source.getConnection();
                    var update =
                            connection.prepareStatement(
                                    "UPDATE " + table + " SET payload=?,payload_hash=?")) {
                update.setBytes(1, payload);
                update.setString(2, kind.equals("checksum") ? "0".repeat(64) : hash);
                update.executeUpdate();
            }
            var failure =
                    assertThrows(
                            RunStoreException.class,
                            () -> {
                                if (outbox) store.pendingEvents(initial.runId(), 0, 1);
                                else store.load(initial.runId());
                            });
            assertEquals(RunStoreException.Code.CORRUPT_DATA, failure.code());
            assertFalse(failure.toString().contains("private_credential"));
            assertNull(failure.getCause());
        }
    }

    @Test
    void invalidIdentifiersLimitsPagesAndStateAreRejected() {
        var initial = initial();
        assertThrows(IllegalArgumentException.class, () -> new StoreLimits(1, 1, 1, 1, 1, 1, 1, 1));
        assertThrows(
                IllegalArgumentException.class,
                () -> next(initial, -1, 1, RunState.RUNNING, false, Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () -> next(initial, 0, 0, RunState.RUNNING, false, Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () -> next(initial, 1, 1, RunState.SUCCEEDED, true, Values.empty()));
        assertThrows(
                IllegalArgumentException.class, () -> initial(Values.of("object", new Object())));
        assertThrows(
                IllegalArgumentException.class,
                () -> new StoreCommit(0, initial, List.of(), Set.of()));
        var one = next(initial, Values.empty());
        var wrong =
                new StoredEvent(
                        UUID.randomUUID(), UUID.randomUUID(), 1, 1, "EVENT", Values.empty());
        assertThrows(IllegalArgumentException.class, () -> commit(one, wrong));
        assertFalse(initial.toString().contains("checkpoint"));
        try (var store = open(source())) {
            assertThrows(IllegalArgumentException.class, () -> store.create(one));
            assertThrows(IllegalArgumentException.class, () -> store.claim(initial.runId(), -1, 1));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.pendingEvents(initial.runId(), 0, 0));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.pendingEvents(initial.runId(), -1, 1));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.pruneAcknowledged(initial.runId(), 1, -1, 1));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.acknowledge(initial.runId(), 0, UUID.randomUUID()));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException failure) {
            throw new AssertionError(failure);
        }
    }

    @FunctionalInterface
    private interface ConnectionOperation {
        Object apply(Method method, Object[] args) throws Throwable;
    }

    private static Connection connectionProxy(
            Connection connection, ConnectionOperation operation) {
        return (Connection)
                Proxy.newProxyInstance(
                        JdbcRunStoreTest.class.getClassLoader(),
                        new Class<?>[] {Connection.class},
                        (proxy, method, args) -> operation.apply(method, args));
    }

    private static DataSource dataSource(
            DataSource target,
            java.util.function.UnaryOperator<Connection> wrap,
            AtomicInteger connections) {
        return (DataSource)
                Proxy.newProxyInstance(
                        JdbcRunStoreTest.class.getClassLoader(),
                        new Class<?>[] {DataSource.class},
                        (proxy, method, args) -> {
                            Object value = invoke(target, method, args);
                            if (value instanceof Connection connection) {
                                connections.incrementAndGet();
                                return wrap.apply(connection);
                            }
                            return value;
                        });
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
