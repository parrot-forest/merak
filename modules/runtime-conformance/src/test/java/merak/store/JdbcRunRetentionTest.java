package merak.store;

import merak.api.*;
import merak.graph.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.*;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class JdbcRunRetentionTest {
    @TempDir Path files;
    private static final Instant NOW = Instant.parse("2026-11-30T04:00:00Z");

    private static final class TestClock extends Clock {
        final AtomicReference<Instant> time = new AtomicReference<>(NOW);

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return time.get();
        }
    }

    private static JdbcDataSource source() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=5000");
        return source;
    }

    private static JdbcRunStore open(JdbcDataSource source, Clock clock) {
        var store = new JdbcRunStore(source, StoreLimits.defaults(), clock);
        store.initialize();
        return store;
    }

    private static StoredRun run(RunState state) {
        return run(UUID.randomUUID(), state, Values.empty());
    }

    private static StoredRun run(UUID id, RunState state, Values values) {
        return new StoredRun(
                id,
                0,
                1,
                new GraphReference("sample", "1", 1, "a".repeat(64), "handler.1"),
                new TaskReference("checkpoint", "1"),
                NOW.minusSeconds(86400),
                Optional.empty(),
                state,
                false,
                values);
    }

    private static StoredRun next(StoredRun old, RunState state) {
        return new StoredRun(
                old.runId(),
                old.revision() + 1,
                old.ownerEpoch(),
                old.graph(),
                old.codec(),
                old.createdAt(),
                old.deadline(),
                state,
                false,
                old.checkpoint());
    }

    private static StoredEvent event(StoredRun run, long sequence) {
        return new StoredEvent(
                UUID.randomUUID(),
                run.runId(),
                sequence,
                run.revision(),
                "CHANGED",
                Values.of("sequence", sequence));
    }

    private static void sql(JdbcDataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static long scalar(JdbcDataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery(sql)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private static byte[] blob(JdbcDataSource source) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT payload FROM merak_run")) {
            assertTrue(rows.next());
            return rows.getBytes(1);
        }
    }

    private static RunArchive archive(JdbcRunStore store, StoredRun run) {
        return store.prepareArchive(run.runId(), run.revision(), run.ownerEpoch()).orElseThrow();
    }

    private static void rejectSchemaOne(JdbcDataSource source, Clock clock, StoredRun run) {
        try (var store = new JdbcRunStore(source, StoreLimits.defaults(), clock)) {
            assertEquals(
                    RunStoreException.Code.INCOMPATIBLE_SCHEMA,
                    assertThrows(RunStoreException.class, store::initialize).code());
            assertThrows(IllegalStateException.class, () -> store.load(run.runId()));
            assertThrows(
                    IllegalStateException.class,
                    () -> store.claim(run.runId(), run.revision(), run.ownerEpoch()));
        }
    }

    @Test
    void rejectedSchemaPreservesOriginalBytesStateEventsAndBothDeduplicationDirections()
            throws Exception {
        var source = source();
        var clock = new TestClock();
        var values =
                Values.copyOf(
                        Map.of(
                                "long",
                                9L,
                                "integer",
                                9,
                                "decimal",
                                new BigDecimal("0.00100"),
                                "big",
                                new BigInteger("98765432109876543210")));
        var run = run(UUID.randomUUID(), RunState.SUCCEEDED, values);
        var event = event(run, 7);
        byte[] original;
        try (var old = open(source, clock)) {
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    old.commit(StoreCommit.initial(run, List.of(event), Set.of(event.eventId()))));
            original = blob(source);
        }
        sql(source, "DROP TABLE merak_lifecycle");
        sql(source, "UPDATE merak_schema SET format_version=1");
        rejectSchemaOne(source, clock, run);
        assertEquals(1, scalar(source, "SELECT format_version FROM merak_schema"));
        assertArrayEquals(original, blob(source));
        assertEquals(2, scalar(source, "SELECT COUNT(*) FROM merak_received"));
        assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_outbox"));
        assertEquals(
                0,
                scalar(
                        source,
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='MERAK_LIFECYCLE'"));
        assertEquals(0, scalar(source, "SELECT revision FROM merak_run"));
        assertEquals(1, scalar(source, "SELECT owner_epoch FROM merak_run"));
    }

    @Test
    void oldTerminalCannotAcquireNewRetentionMetadataThroughObservation() throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.FAILED);
        try (var old = open(source, clock)) {
            old.create(run);
        }
        sql(source, "DROP TABLE merak_lifecycle");
        sql(source, "UPDATE merak_schema SET format_version=1");
        byte[] original = blob(source);
        rejectSchemaOne(source, clock, run);
        assertArrayEquals(original, blob(source));
        assertEquals(
                0,
                scalar(
                        source,
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='MERAK_LIFECYCLE'"));
        assertEquals(1, scalar(source, "SELECT format_version FROM merak_schema"));
    }

    @Test
    void lifecycleTableDoesNotAuthorizeRepairOfAnOldSchemaMarker() throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        try (var old = open(source, clock)) {
            old.create(run);
        }
        byte[] original = blob(source);
        sql(source, "UPDATE merak_schema SET format_version=1");
        rejectSchemaOne(source, clock, run);
        assertArrayEquals(original, blob(source));
        assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_lifecycle"));
        assertEquals(1, scalar(source, "SELECT format_version FROM merak_schema"));
    }

    @Test
    void rejectedOldFileAndItsSeparatelyRestoredBackupKeepTheirData() throws Exception {
        var source = new JdbcDataSource();
        source.setURL(
                "jdbc:h2:file:"
                        + files.resolve("original")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        var clock = new TestClock();
        var run = run(RunState.WAITING);
        var event = event(run, 5);
        var input = UUID.randomUUID();
        try (var store = open(source, clock)) {
            store.commit(StoreCommit.initial(run, List.of(event), Set.of(input)));
        }
        sql(source, "DROP TABLE merak_lifecycle");
        sql(source, "UPDATE merak_schema SET format_version=1");
        byte[] original = blob(source);
        var backup = files.resolve("schema1.mv.db.backup");
        Files.copy(files.resolve("original.mv.db"), backup);
        byte[] backupBytes = Files.readAllBytes(backup);
        rejectSchemaOne(source, clock, run);
        Files.copy(backup, files.resolve("restored.mv.db"));
        var restored = new JdbcDataSource();
        restored.setURL(
                "jdbc:h2:file:"
                        + files.resolve("restored")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        rejectSchemaOne(restored, clock, run);
        assertArrayEquals(backupBytes, Files.readAllBytes(backup));
        for (var candidate : List.of(source, restored)) {
            assertArrayEquals(original, blob(candidate));
            assertEquals(1, scalar(candidate, "SELECT format_version FROM merak_schema"));
            assertEquals(2, scalar(candidate, "SELECT COUNT(*) FROM merak_received"));
            assertEquals(1, scalar(candidate, "SELECT COUNT(*) FROM merak_outbox"));
            assertEquals(
                    0,
                    scalar(
                            candidate,
                            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='MERAK_LIFECYCLE'"));
        }
    }

    @Test
    void missingLifecycleRowIsCorruptAndIsNeverRecreated() throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        try (var store = open(source, clock)) {
            store.create(run);
            byte[] original = blob(source);
            sql(source, "DELETE FROM merak_lifecycle");
            List<Runnable> operations =
                    List.of(
                            () -> store.load(run.runId()),
                            () -> store.claim(run.runId(), run.revision(), run.ownerEpoch()),
                            () ->
                                    store.prepareArchive(
                                            run.runId(), run.revision(), run.ownerEpoch()),
                            () -> store.scanRuns(Optional.empty(), 8));
            for (var operation : operations) {
                assertEquals(
                        RunStoreException.Code.CORRUPT_DATA,
                        assertThrows(RunStoreException.class, operation::run).code());
                assertArrayEquals(original, blob(source));
                assertEquals(0, scalar(source, "SELECT COUNT(*) FROM merak_lifecycle"));
                assertEquals(0, scalar(source, "SELECT revision FROM merak_run"));
                assertEquals(1, scalar(source, "SELECT owner_epoch FROM merak_run"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"future", "missing", "nullable", "index", "type"})
    void incompatibleLifecycleIsRejectedWithoutRepairOrReplay(String failure) throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.RUNNING);
        try (var store = open(source, clock)) {
            store.create(run);
        }
        sql(
                source,
                switch (failure) {
                    case "future" -> "UPDATE merak_schema SET format_version=3";
                    case "missing" -> "DROP TABLE merak_lifecycle";
                    case "nullable" ->
                            "ALTER TABLE merak_lifecycle ALTER COLUMN phase DROP NOT NULL";
                    case "index" ->
                            "ALTER TABLE merak_lifecycle DROP CONSTRAINT merak_lifecycle_retention";
                    default -> "ALTER TABLE merak_lifecycle ALTER COLUMN revision INTEGER";
                });
        var store = new JdbcRunStore(source);
        assertEquals(
                RunStoreException.Code.INCOMPATIBLE_SCHEMA,
                assertThrows(RunStoreException.class, store::initialize).code());
        assertThrows(IllegalStateException.class, () -> store.create(run));
        assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_run"));
        store.close();
    }

    @Test
    void initializedWriterAlsoRejectsFutureSchema() throws Exception {
        var source = source();
        try (var store = open(source, new TestClock())) {
            sql(source, "UPDATE merak_schema SET format_version=3");
            assertEquals(
                    RunStoreException.Code.INCOMPATIBLE_SCHEMA,
                    assertThrows(RunStoreException.class, () -> store.create(run(RunState.RUNNING)))
                            .code());
            assertEquals(0, scalar(source, "SELECT COUNT(*) FROM merak_run"));
        }
    }

    @Test
    void pendingOutboxAndActiveOrSuspendedRunsCannotBeArchived() {
        try (var store = open(source(), new TestClock())) {
            var active = run(RunState.RUNNING);
            store.create(active);
            assertTrue(store.prepareArchive(active.runId(), 0, 1).isEmpty());
            var suspended =
                    new StoredRun(
                            UUID.randomUUID(),
                            0,
                            1,
                            active.graph(),
                            active.codec(),
                            active.createdAt(),
                            active.deadline(),
                            RunState.WAITING,
                            true,
                            Values.empty());
            store.create(suspended);
            assertTrue(store.prepareArchive(suspended.runId(), 0, 1).isEmpty());
            var terminal = run(RunState.CANCELLED);
            var event = event(terminal, 1);
            store.commit(StoreCommit.initial(terminal, List.of(event), Set.of()));
            assertTrue(store.prepareArchive(terminal.runId(), 0, 1).isEmpty());
            assertTrue(store.acknowledge(terminal.runId(), 1, event.eventId()));
            assertTrue(store.prepareArchive(terminal.runId(), 1, 1).isEmpty());
            assertTrue(store.prepareArchive(terminal.runId(), 0, 2).isEmpty());
            assertTrue(store.prepareArchive(UUID.randomUUID(), 0, 1).isEmpty());
            assertEquals(terminal, archive(store, terminal).run());
        }
    }

    @Test
    void actualArchiveFileRoundTripThenBoundedRetirementPreservesPermanentIdentity()
            throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        var inbound = UUID.randomUUID();
        try (var store = open(source, clock)) {
            var events = List.of(event(run, 2), event(run, 4), event(run, 8));
            store.commit(StoreCommit.initial(run, events, Set.of(inbound)));
            for (var event : events) assertTrue(store.acknowledge(run.runId(), 1, event.eventId()));
            var archive = archive(store, run);
            var file = files.resolve("completed.zip");
            Files.write(file, archive.encoded(), StandardOpenOption.CREATE_NEW);
            var saved =
                    RunArchive.read(
                            Files.readAllBytes(file), archive.receipt().archiveSha256(), 1_048_576);
            assertEquals(run, saved.run());
            assertEquals(8, saved.lastSequence());
            var receipt = saved.receipt();
            var first = store.retire(receipt, NOW, 2);
            assertEquals(new RunRetirement(RunRetirement.Status.IN_PROGRESS, 2), first);
            assertTrue(store.isRetired(run.runId()));
            assertEquals(run, store.load(run.runId()).orElseThrow());
            assertTrue(store.prepareArchive(run.runId(), 0, 1).isEmpty());
            assertEquals(0, store.pruneAcknowledged(run.runId(), 1, 100, 2));
            assertFalse(store.acknowledge(run.runId(), 1, events.get(2).eventId()));
            var late = next(run, RunState.SUCCEEDED);
            assertEquals(
                    RunStore.WriteResult.CONFLICT,
                    store.commit(new StoreCommit(0, late, List.of(), Set.of())));
            var fakeReconciliation =
                    new StateReconciliation(
                            new StoreCommit(0, late, List.of(event(late, 9)), Set.of()),
                            "session",
                            1);
            assertEquals(RunStore.WriteResult.CONFLICT, store.reconcile(fakeReconciliation));
            int removed = first.removedEntries();
            RunRetirement step;
            do {
                step = store.retire(receipt, NOW.minusSeconds(86400), 2);
                assertTrue(step.removedEntries() <= 2);
                removed += step.removedEntries();
            } while (step.status() == RunRetirement.Status.IN_PROGRESS);
            assertEquals(RunRetirement.Status.PURGED, step.status());
            assertEquals(7, removed);
            assertTrue(store.load(run.runId()).isEmpty());
            assertTrue(store.scanRuns(Optional.empty(), 10).isEmpty());
            assertFalse(store.create(run));
            assertFalse(store.hasReceived(run.runId(), inbound));
            assertEquals(
                    new RunRetirement(RunRetirement.Status.PURGED, 0),
                    store.retire(receipt, NOW, 1));
            assertEquals(0, scalar(source, "SELECT COUNT(*) FROM merak_outbox"));
            assertEquals(0, scalar(source, "SELECT COUNT(*) FROM merak_received"));
            assertEquals(
                    1, scalar(source, "SELECT COUNT(*) FROM merak_lifecycle WHERE phase='PURGED'"));
        }
        try (var reopened = open(source, clock)) {
            assertTrue(reopened.isRetired(run.runId()));
            assertFalse(reopened.create(run));
        }
    }

    @Test
    void clockRollbackCannotMakeRetentionExpireEarlyAndOldArchiveCannotFreezeNewSnapshot() {
        var source = source();
        var clock = new TestClock();
        var active = run(RunState.RUNNING);
        try (var store = open(source, clock)) {
            store.create(active);
            clock.time.set(NOW.minusSeconds(3600));
            var terminal = next(active, RunState.SUCCEEDED);
            store.commit(new StoreCommit(0, terminal, List.of(), Set.of()));
            var archive = archive(store, terminal);
            assertEquals(NOW, archive.touchedAt());
            assertEquals(
                    RunRetirement.Status.NOT_ELIGIBLE,
                    store.retire(archive.receipt(), NOW.minusMillis(1), 1).status());
            var wrong =
                    new RunArchiveReceipt(
                            terminal.runId(),
                            0,
                            1,
                            0,
                            archive.receipt().payloadSha256(),
                            archive.receipt().archiveSha256());
            assertEquals(RunRetirement.Status.CONFLICT, store.retire(wrong, NOW, 1).status());
            assertFalse(store.isRetired(terminal.runId()));
            assertEquals(
                    RunRetirement.Status.PURGED, store.retire(archive.receipt(), NOW, 1).status());
            assertEquals(RunRetirement.Status.CONFLICT, store.retire(wrong, NOW, 1).status());
        }
    }

    @Test
    void acknowledgementPruningInvalidatesArchiveWhenRetentionClockAdvances() {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        try (var store = open(source, clock)) {
            var event = event(run, 1);
            store.commit(StoreCommit.initial(run, List.of(event), Set.of()));
            store.acknowledge(run.runId(), 1, event.eventId());
            var old = archive(store, run);
            clock.time.set(NOW.plusSeconds(1));
            assertEquals(1, store.pruneAcknowledged(run.runId(), 1, 1, 1));
            assertEquals(
                    RunRetirement.Status.CONFLICT,
                    store.retire(old.receipt(), NOW.plusSeconds(2), 1).status());
            assertEquals(
                    RunRetirement.Status.PURGED,
                    store.retire(archive(store, run).receipt(), NOW.plusSeconds(2), 1).status());
        }
    }

    @Test
    void scanIsKeysetOrderedImmutableAndBoundedByBytes() {
        var source = source();
        var clock = new TestClock();
        var bounds = new StoreLimits(4096, 2048, 4096, 2, 8, 8, 8, 2);
        try (var store = new JdbcRunStore(source, bounds, clock)) {
            store.initialize();
            var runs = new ArrayList<StoredRun>();
            for (int i = 1; i <= 7; i++) {
                var run =
                        run(
                                UUID.fromString("00000000-0000-0000-0000-00000000000" + i),
                                RunState.RUNNING,
                                Values.of("body", "x".repeat(1800)));
                runs.add(run);
                store.create(run);
            }
            var page = store.scanRuns(Optional.empty(), 8);
            assertEquals(List.of(runs.get(0)), page);
            assertThrows(UnsupportedOperationException.class, page::clear);
            var seen = new ArrayList<StoredRun>();
            Optional<UUID> cursor = Optional.empty();
            for (; ; ) {
                var next = store.scanRuns(cursor, 8);
                if (next.isEmpty()) break;
                assertTrue(next.size() <= 8);
                seen.addAll(next);
                cursor = Optional.of(next.get(next.size() - 1).runId());
            }
            assertEquals(runs, seen);
            assertThrows(IllegalArgumentException.class, () -> store.scanRuns(Optional.empty(), 9));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"phase", "revision", "epoch", "hash", "sequence", "terminal", "archive"})
    void corruptedCatalogFailsExplicitlyInsteadOfAcceptingWrites(String field) throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        try (var store = open(source, clock)) {
            store.create(run);
            sql(
                    source,
                    "UPDATE merak_lifecycle SET "
                            + switch (field) {
                                case "phase" -> "phase='UNKNOWN'";
                                case "revision" -> "revision=9";
                                case "epoch" -> "owner_epoch=9";
                                case "hash" -> "payload_hash='" + "b".repeat(64) + "'";
                                case "sequence" -> "last_sequence=9";
                                case "terminal" -> "terminal=FALSE";
                                default -> "archive_hash='bad'";
                            });
            assertEquals(
                    RunStoreException.Code.CORRUPT_DATA,
                    assertThrows(RunStoreException.class, () -> store.load(run.runId())).code());
            assertEquals(
                    RunStoreException.Code.CORRUPT_DATA,
                    assertThrows(RunStoreException.class, () -> archive(store, run)).code());
        }
    }

    @Test
    void concurrentRetirementAndCreateCannotResurrectThePurgedRun() throws Exception {
        var source = source();
        var clock = new TestClock();
        var pool = Executors.newFixedThreadPool(4);
        try (var first = open(source, clock);
                var second = open(source, clock)) {
            for (int round = 0; round < 20; round++) {
                var run = run(RunState.SUCCEEDED);
                first.create(run);
                var receipt = archive(first, run).receipt();
                var start = new CountDownLatch(1);
                var retireOne =
                        pool.submit(
                                () -> {
                                    start.await();
                                    return first.retire(receipt, NOW, 1);
                                });
                var retireTwo =
                        pool.submit(
                                () -> {
                                    start.await();
                                    return second.retire(receipt, NOW, 1);
                                });
                var create =
                        pool.submit(
                                () -> {
                                    start.await();
                                    return second.create(run);
                                });
                start.countDown();
                assertEquals(
                        RunRetirement.Status.PURGED, retireOne.get(10, TimeUnit.SECONDS).status());
                assertEquals(
                        RunRetirement.Status.PURGED, retireTwo.get(10, TimeUnit.SECONDS).status());
                assertFalse(create.get(10, TimeUnit.SECONDS));
                assertTrue(first.isRetired(run.runId()));
                assertTrue(first.load(run.runId()).isEmpty());
                assertFalse(first.create(run));
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentReadersNeverMixRevisionsAndEpochsWithLifecycleMetadata() throws Exception {
        var source = source();
        var clock = new TestClock();
        var pool = Executors.newFixedThreadPool(5);
        try (var store = open(source, clock);
                var reader = open(source, clock)) {
            var original = run(RunState.RUNNING);
            store.create(original);
            var start = new CountDownLatch(1);
            var work = new ArrayList<Callable<Void>>();
            work.add(
                    () -> {
                        start.await();
                        var current = original;
                        for (int i = 0; i < 100; i++) {
                            if (i % 10 == 0)
                                current =
                                        store.claim(
                                                        current.runId(),
                                                        current.revision(),
                                                        current.ownerEpoch())
                                                .orElseThrow();
                            var next = next(current, RunState.RUNNING);
                            assertEquals(
                                    RunStore.WriteResult.APPLIED,
                                    store.commit(
                                            new StoreCommit(
                                                    current.revision(),
                                                    next,
                                                    List.of(),
                                                    Set.of())));
                            current = next;
                        }
                        return null;
                    });
            for (int i = 0; i < 4; i++)
                work.add(
                        () -> {
                            start.await();
                            for (int read = 0; read < 120; read++) {
                                assertEquals(
                                        original.runId(),
                                        reader.load(original.runId()).orElseThrow().runId());
                                assertEquals(1, reader.scanRuns(Optional.empty(), 1).size());
                            }
                            return null;
                        });
            var futures = new ArrayList<Future<Void>>();
            for (var task : work) futures.add(pool.submit(task));
            start.countDown();
            for (var done : futures) done.get(15, TimeUnit.SECONDS);
            var loaded = store.load(original.runId()).orElseThrow();
            assertEquals(110, loaded.revision());
            assertEquals(11, loaded.ownerEpoch());
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void corruptChildCountersRollbackTheFreezeAndAllDeletions() throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        try (var store = open(source, clock)) {
            var event = event(run, 1);
            store.commit(StoreCommit.initial(run, List.of(event), Set.of()));
            store.acknowledge(run.runId(), 1, event.eventId());
            var archive = archive(store, run);
            sql(source, "UPDATE merak_run SET event_count=0");
            assertEquals(
                    RunStoreException.Code.CORRUPT_DATA,
                    assertThrows(
                                    RunStoreException.class,
                                    () -> store.retire(archive.receipt(), NOW, 1))
                            .code());
            assertFalse(store.isRetired(run.runId()));
            assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_outbox"));
            assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_received"));
            assertEquals(run, store.load(run.runId()).orElseThrow());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "eventChecksum",
                "eventType",
                "eventRevision",
                "eventSequence",
                "receiptDirection",
                "receiptRevision",
                "receiptId"
            })
    void corruptedAcknowledgedRowsCannotBeSilentlyDeletedByRetirement(String kind)
            throws Exception {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        try (var store = open(source, clock)) {
            var event = event(run, 1);
            store.commit(StoreCommit.initial(run, List.of(event), Set.of()));
            store.acknowledge(run.runId(), 1, event.eventId());
            var archive = archive(store, run);
            sql(
                    source,
                    switch (kind) {
                        case "eventChecksum" ->
                                "UPDATE merak_outbox SET payload_hash='" + "0".repeat(64) + "'";
                        case "eventType" -> "UPDATE merak_outbox SET event_type='invalid type'";
                        case "eventRevision" -> "UPDATE merak_outbox SET revision=9";
                        case "eventSequence" -> "UPDATE merak_outbox SET sequence_no=9";
                        case "receiptDirection" -> "UPDATE merak_received SET direction=2";
                        case "receiptRevision" -> "UPDATE merak_received SET revision=9";
                        default -> "UPDATE merak_received SET event_id='invalid'";
                    });
            assertEquals(
                    RunStoreException.Code.CORRUPT_DATA,
                    assertThrows(
                                    RunStoreException.class,
                                    () -> store.retire(archive.receipt(), NOW, 8))
                            .code());
            assertFalse(store.isRetired(run.runId()));
            assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_outbox"));
            assertEquals(1, scalar(source, "SELECT COUNT(*) FROM merak_received"));
            assertEquals(run, store.load(run.runId()).orElseThrow());
        }
    }

    @Test
    void retirementEventValidationAlsoHonorsThePerPageByteBudget() {
        var source = source();
        var clock = new TestClock();
        var run = run(RunState.SUCCEEDED);
        var bounds = new StoreLimits(4096, 2048, 4096, 2, 4, 8, 8, 2);
        try (var store = new JdbcRunStore(source, bounds, clock)) {
            store.initialize();
            var events = new ArrayList<StoredEvent>();
            // 逐个提交，保证原提交也遵守整个事务字节上限。
            var active =
                    new StoredRun(
                            run.runId(),
                            0,
                            1,
                            run.graph(),
                            run.codec(),
                            run.createdAt(),
                            run.deadline(),
                            RunState.RUNNING,
                            false,
                            Values.empty());
            store.create(active);
            var current = active;
            for (int i = 1; i <= 3; i++) {
                var next = next(current, i == 3 ? RunState.SUCCEEDED : RunState.RUNNING);
                var event =
                        new StoredEvent(
                                UUID.randomUUID(),
                                run.runId(),
                                i,
                                next.revision(),
                                "BODY",
                                Values.of("body", "x".repeat(1500)));
                assertEquals(
                        RunStore.WriteResult.APPLIED,
                        store.commit(
                                new StoreCommit(
                                        current.revision(), next, List.of(event), Set.of())));
                events.add(event);
                current = next;
            }
            for (var event : events) store.acknowledge(run.runId(), 1, event.eventId());
            var archive = archive(store, current);
            var first = store.retire(archive.receipt(), NOW, 8);
            assertEquals(RunRetirement.Status.IN_PROGRESS, first.status());
            assertEquals(5, first.removedEntries());
            assertEquals(
                    new RunRetirement(RunRetirement.Status.PURGED, 1),
                    store.retire(archive.receipt(), NOW, 8));
        }
    }
}
