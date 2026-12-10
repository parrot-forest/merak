package example;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.Clock;
import java.time.ZoneOffset;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class JdbcStoreConsumerTest {
    @org.junit.jupiter.api.io.TempDir Path files;

    @Test
    void installedJarMaintenanceScanKeepsPausedRunAndAliasesAndReleasesOnlyArchivedGraph()
            throws Exception {
        assertTrue(
                GraphRegistry.class
                        .getResource("GraphRegistry.class")
                        .toString()
                        .startsWith("jar:"));
        var graphs = new GraphRegistry(3, 1);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("value", "1"),
                                config -> {
                                    throw new AssertionError("maintenance must not call factories");
                                });
        var publications = new ArrayList<PublishedGraph>();
        for (String version : List.of("1", "2", "3"))
            publications.add(
                    graphs.publish(
                            "versions",
                            version,
                            "handler",
                            ActorAgentGraph.builder()
                                    .node(
                                            "value",
                                            List.of(),
                                            tasks.bind(
                                                    new merak.graph.TaskReference("value", "1"),
                                                    Values.of("version", version)))
                                    .build(),
                            version.equals("3") ? "stable" : null));
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var now = Instant.parse("2026-11-30T00:00:00Z");
        var paused =
                new StoredRun(
                        UUID.randomUUID(),
                        0,
                        1,
                        publications.get(0).reference(),
                        new TaskReference("checkpoint", "1"),
                        now,
                        Optional.empty(),
                        RunState.WAITING,
                        true,
                        Values.empty());
        var terminal =
                new StoredRun(
                        UUID.randomUUID(),
                        0,
                        1,
                        publications.get(1).reference(),
                        paused.codec(),
                        now,
                        Optional.empty(),
                        RunState.SUCCEEDED,
                        false,
                        Values.empty());
        try (var store =
                new JdbcRunStore(
                        source, StoreLimits.defaults(), Clock.fixed(now, ZoneOffset.UTC))) {
            store.initialize();
            store.create(paused);
            store.create(terminal);
            assertEquals(3, graphs.copyRetaining(references(store)).versions().size());
            var archive = store.prepareArchive(terminal.runId(), 0, 1).orElseThrow();
            var path = files.resolve("version2.zip");
            Files.write(path, archive.encoded(), StandardOpenOption.CREATE_NEW);
            var saved =
                    RunArchive.read(
                            Files.readAllBytes(path),
                            archive.receipt().archiveSha256(),
                            StoreLimits.defaults().maxCheckpointBytes());
            assertEquals(
                    RunRetirement.Status.PURGED, store.retire(saved.receipt(), now, 1).status());
            var compacted = graphs.copyRetaining(references(store));
            assertEquals(
                    List.of(publications.get(0).reference(), publications.get(2).reference()),
                    compacted.versions());
            assertEquals(
                    publications.get(2).reference(),
                    compacted.resolveAlias("versions", "stable").reference());
            assertEquals(paused.graph(), compacted.resolve(paused.graph()).reference());
            assertThrows(IllegalArgumentException.class, () -> compacted.resolve(terminal.graph()));
            assertEquals(3, graphs.versions().size());
        }
    }

    private static Set<GraphReference> references(RunStore store) {
        var references = new LinkedHashSet<GraphReference>();
        Optional<UUID> cursor = Optional.empty();
        for (; ; ) {
            var page = store.scanRuns(cursor, 1);
            if (page.isEmpty()) return references;
            for (var run : page) references.add(run.graph());
            cursor = Optional.of(page.get(page.size() - 1).runId());
        }
    }

    @Test
    void installedJarArchivesToARealFileAndResumesBoundedRetirementAfterReopen() throws Exception {
        assertTrue(RunArchive.class.getResource("RunArchive.class").toString().startsWith("jar:"));
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var now = Instant.parse("2026-11-30T00:00:00Z");
        var clock = Clock.fixed(now, ZoneOffset.UTC);
        var id = UUID.randomUUID();
        var run =
                new StoredRun(
                        id,
                        0,
                        1,
                        new GraphReference("archive", "1", 1, "a".repeat(64), "handler"),
                        new TaskReference("checkpoint", "1"),
                        now,
                        Optional.empty(),
                        RunState.SUCCEEDED,
                        false,
                        Values.of("fee", new BigDecimal("0.00100")));
        var event = new StoredEvent(UUID.randomUUID(), id, 7, 0, "DONE", Values.empty());
        var file = files.resolve("archive.zip");
        RunArchiveReceipt receipt;
        try (var store = new JdbcRunStore(source, StoreLimits.defaults(), clock)) {
            store.initialize();
            assertTrue(store.supportsRetention());
            store.commit(StoreCommit.initial(run, List.of(event), Set.of(event.eventId())));
            assertTrue(store.acknowledge(id, 1, event.eventId()));
            assertEquals(List.of(run), store.scanRuns(Optional.empty(), 1));
            var archive = store.prepareArchive(id, 0, 1).orElseThrow();
            Files.write(file, archive.encoded(), StandardOpenOption.CREATE_NEW);
            receipt = archive.receipt();
            assertEquals(
                    new RunRetirement(RunRetirement.Status.IN_PROGRESS, 1),
                    store.retire(receipt, now, 1));
            assertTrue(store.isRetired(id));
        }
        try (var store = new JdbcRunStore(source, StoreLimits.defaults(), clock)) {
            store.initialize();
            var saved =
                    RunArchive.read(
                            Files.readAllBytes(file),
                            receipt.archiveSha256(),
                            StoreLimits.defaults().maxCheckpointBytes());
            assertEquals(run, saved.run());
            assertEquals(receipt, saved.receipt());
            assertEquals(
                    new RunRetirement(RunRetirement.Status.IN_PROGRESS, 1),
                    store.retire(receipt, now, 1));
            assertEquals(
                    new RunRetirement(RunRetirement.Status.PURGED, 1),
                    store.retire(receipt, now, 1));
            assertTrue(store.load(id).isEmpty());
            assertFalse(store.create(run));
            assertTrue(store.isRetired(id));
            assertTrue(store.scanRuns(Optional.empty(), 1).isEmpty());
        }
    }

    @Test
    void installedJarCreatesInitialStateAndOutboxInOneTransaction() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var id = UUID.randomUUID();
        var initial =
                new StoredRun(
                        id,
                        0,
                        1,
                        new GraphReference("atomic.initial", "1", 1, "a".repeat(64), "handler.1"),
                        new TaskReference("checkpoint", "1"),
                        Instant.now(),
                        Optional.empty(),
                        RunState.WAITING,
                        false,
                        Values.of("saved", 42));
        var event = new StoredEvent(UUID.randomUUID(), id, 1, 0, "WAITING", Values.empty());
        var input = UUID.randomUUID();
        try (var store = new JdbcRunStore(source)) {
            store.initialize();
            var creation = StoreCommit.initial(initial, List.of(event), Set.of(input));
            assertEquals(-1, creation.expectedRevision());
            assertEquals(RunStore.WriteResult.APPLIED, store.commit(creation));
            assertEquals(initial, store.load(id).orElseThrow());
            assertEquals(List.of(event), store.pendingEvents(id, 0, 128));
            assertTrue(store.hasReceived(id, input));
            assertEquals(RunStore.WriteResult.CONFLICT, store.commit(creation));
            assertEquals(1, store.claim(id, 0, 1).orElseThrow().revision());
        }
    }

    @Test
    void realJarStoresTypedCheckpointOutboxAndReceivedEventThenFencesStaleOwner() {
        assertTrue(
                JdbcRunStore.class.getResource("JdbcRunStore.class").toString().startsWith("jar:"));
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var id = UUID.randomUUID();
        var initial =
                new StoredRun(
                        id,
                        0,
                        1,
                        new GraphReference("consumer.graph", "1", 1, "a".repeat(64), "handler.1"),
                        new TaskReference("checkpoint", "1"),
                        Instant.parse("2026-11-29T00:00:00Z"),
                        Optional.empty(),
                        RunState.RUNNING,
                        false,
                        Values.of("initial", true));
        var received = UUID.randomUUID();
        var published = UUID.randomUUID();
        try (var store = new JdbcRunStore(source)) {
            store.initialize();
            assertTrue(store.create(initial));
            var next =
                    new StoredRun(
                            id,
                            1,
                            1,
                            initial.graph(),
                            initial.codec(),
                            initial.createdAt(),
                            initial.deadline(),
                            RunState.WAITING,
                            true,
                            Values.copyOf(
                                    Map.of(
                                            "count",
                                            42,
                                            "long",
                                            42L,
                                            "fee",
                                            new BigDecimal("1.2300"))));
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    store.commit(
                            new StoreCommit(
                                    0,
                                    next,
                                    List.of(
                                            new StoredEvent(
                                                    published,
                                                    id,
                                                    3,
                                                    1,
                                                    "WAITING",
                                                    Values.empty())),
                                    Set.of(received))));
            assertEquals(next, store.load(id).orElseThrow());
        }
        try (var store = new JdbcRunStore(source)) {
            store.initialize();
            assertTrue(store.hasReceived(id, received));
            assertEquals(1, store.pendingEvents(id, 0, 1).size());
            var claimed = store.claim(id, 1, 1).orElseThrow();
            assertEquals(2, claimed.ownerEpoch());
            assertTrue(claimed.suspended());
            assertEquals(42, claimed.checkpoint().require("count", Integer.class));
            assertEquals(42L, claimed.checkpoint().require("long", Long.class));
            assertEquals(
                    new BigDecimal("1.2300"),
                    claimed.checkpoint().require("fee", BigDecimal.class));
            assertFalse(store.acknowledge(id, 1, published));
            assertTrue(store.acknowledge(id, 2, published));
            assertEquals(1, store.pruneAcknowledged(id, 2, 3, 1));
            assertTrue(store.pendingEvents(id, 0, 1).isEmpty());
        }
    }
}
