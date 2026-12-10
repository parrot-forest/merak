package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.io.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

/** outbox至少一次交付；接收方的独立唯一键事务提供幂等，Merak的ACK不冒领分布式事务。 */
@Timeout(30)
public class DurableOutboxCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private record Fixture(GraphRegistry graphs, MerakJob job) {}

    private static JdbcDataSource source(String url) {
        var data = new JdbcDataSource();
        data.setURL(url);
        return data;
    }

    private static Fixture fixture(Path directory) {
        var reference = new TaskReference("approval", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            Files.writeString(
                                                    directory.resolve("calls"),
                                                    "called\n",
                                                    StandardOpenOption.CREATE,
                                                    StandardOpenOption.APPEND);
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "approval",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(45),
                                                            1024));
                                        });
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "outbox",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "wait",
                                                List.of(),
                                                tasks.bind(reference, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        return new Fixture(
                graphs, MerakJob.of("outbox", graph).withTimeout(Duration.ofSeconds(50)));
    }

    private static WaitSnapshot waiting(JobHandle handle) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
        while (System.nanoTime() < until) {
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(row -> row.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst();
            if (wait.isPresent()) return wait.get();
            Thread.sleep(2);
        }
        throw new TimeoutException("Wait was not committed");
    }

    private static void initializeSink(JdbcDataSource data) throws SQLException {
        try (var connection = data.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE received (run_id VARCHAR(36) NOT NULL,event_id VARCHAR(36) NOT NULL,sequence_no BIGINT NOT NULL,PRIMARY KEY(run_id,event_id),UNIQUE(run_id,sequence_no))");
        }
    }

    private static boolean receive(DataSource data, StoredEvent event) throws SQLException {
        try (var connection = data.getConnection()) {
            connection.setAutoCommit(false);
            try (var insert = connection.prepareStatement("INSERT INTO received VALUES (?,?,?)")) {
                insert.setString(1, event.runId().toString());
                insert.setString(2, event.eventId().toString());
                insert.setLong(3, event.sequence());
                insert.executeUpdate();
                connection.commit();
                return true;
            } catch (SQLException failure) {
                connection.rollback();
                if (!"23505".equals(failure.getSQLState())) throw failure;
                return false;
            }
        }
    }

    private static long sinkCount(JdbcDataSource data) throws SQLException {
        try (var connection = data.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT COUNT(*) FROM received")) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private static String url(Path path) {
        return "jdbc:h2:file:" + path + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    @ParameterizedTest
    @CsvSource({"receive,before", "receive,after", "ack,before", "ack,after"})
    void killedRelayRedeliversAndNewOwnerAcknowledgesWithoutDuplicatingReceiverEffects(
            String action, String boundary) throws Exception {
        String storeUrl = url(directory.resolve("run")), sinkUrl = url(directory.resolve("sink"));
        var sink = source(sinkUrl);
        initializeSink(sink);
        var fixture = fixture(directory);
        var config =
                merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(32).build();
        UUID id;
        StoredRun suspended;
        List<StoredEvent> original;
        try (var store = new JdbcRunStore(source(storeUrl))) {
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, fixture.graphs()))
                                    .build())) {
                var handle =
                        engine.submitDurable(fixture.job())
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                waiting(handle);
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            suspended = store.load(id).orElseThrow();
            original = store.pendingEvents(id, 0, 128);
            assertTrue(original.size() > 1);
        }
        var first = original.get(0);
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                storeUrl,
                                sinkUrl,
                                directory.toString(),
                                id.toString(),
                                action,
                                boundary)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("relay.log").toFile())
                        .start();
        try {
            var mark = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            while (!Files.exists(mark) && process.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(mark),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("relay.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            boolean acknowledged = action.equals("ack") && boundary.equals("after");
            assertEquals(
                    action.equals("receive") && boundary.equals("before") ? 0 : 1, sinkCount(sink));
            try (var store = new JdbcRunStore(source(storeUrl))) {
                store.initialize();
                assertEquals(suspended, store.load(id).orElseThrow());
                assertEquals(
                        original.size() - (acknowledged ? 1 : 0),
                        store.pendingEvents(id, 0, 128).size());
                var newOwner =
                        store.claim(id, suspended.revision(), suspended.ownerEpoch()).orElseThrow();
                assertEquals(2, newOwner.ownerEpoch());
                assertFalse(store.acknowledge(id, 1, first.eventId()));
                assertEquals(0, store.pruneAcknowledged(id, 1, Long.MAX_VALUE, 128));
                int duplicates = 0;
                for (; ; ) {
                    var page = store.pendingEvents(id, 0, 2);
                    if (page.isEmpty()) break;
                    for (var event : page) {
                        if (!receive(sink, event)) duplicates++;
                        assertTrue(store.acknowledge(id, newOwner.ownerEpoch(), event.eventId()));
                    }
                }
                assertEquals(
                        !acknowledged && !(action.equals("receive") && boundary.equals("before"))
                                ? 1
                                : 0,
                        duplicates);
                assertEquals(original.size(), sinkCount(sink));
                assertTrue(store.pendingEvents(id, 0, 128).isEmpty());
                assertEquals(
                        original.size(),
                        store.pruneAcknowledged(id, newOwner.ownerEpoch(), Long.MAX_VALUE, 128));
                assertEquals(
                        0, store.pruneAcknowledged(id, newOwner.ownerEpoch(), Long.MAX_VALUE, 128));
                assertEquals(original.size(), sinkCount(sink));
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(3, wait.attempt().ownerEpoch());
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS)
                                    .status());
                    assertTrue(handle.await().isSucceed());
                    assertEquals(1, Files.readAllLines(directory.resolve("calls")).size());
                    assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                }
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[2]);
        var action = args[4];
        boolean before = args[5].equals("before");
        var armed = new AtomicBoolean(false);
        DataSource storeSource = source(args[0]), sinkSource = source(args[1]);
        if (action.equals("receive")) sinkSource = gated(sinkSource, directory, before, armed);
        else storeSource = gated(storeSource, directory, before, armed);
        try (var store = new JdbcRunStore(storeSource)) {
            store.initialize();
            var id = UUID.fromString(args[3]);
            var run = store.load(id).orElseThrow();
            var event = store.pendingEvents(id, 0, 1).get(0);
            armed.set(true);
            receive(sinkSource, event);
            store.acknowledge(id, run.ownerEpoch(), event.eventId());
            throw new AssertionError("Relay failed to reach selected transaction");
        }
    }

    private static DataSource gated(
            DataSource source, Path directory, boolean before, AtomicBoolean armed) {
        return (DataSource)
                Proxy.newProxyInstance(
                        DurableOutboxCrashTest.class.getClassLoader(),
                        new Class<?>[] {DataSource.class},
                        (proxy, method, parameters) -> {
                            var result = invoke(source, method, parameters);
                            if (!(result instanceof Connection connection)) return result;
                            return Proxy.newProxyInstance(
                                    DurableOutboxCrashTest.class.getClassLoader(),
                                    new Class<?>[] {Connection.class},
                                    (ignored, call, values) -> {
                                        if (armed.get() && call.getName().equals("commit")) {
                                            if (!before) invoke(connection, call, values);
                                            Files.writeString(
                                                    directory.resolve("boundary.tmp"), "ready");
                                            Files.move(
                                                    directory.resolve("boundary.tmp"),
                                                    directory.resolve("boundary"),
                                                    StandardCopyOption.ATOMIC_MOVE);
                                            new CountDownLatch(1).await();
                                        }
                                        return invoke(connection, call, values);
                                    });
                        });
    }

    private static Object invoke(Object target, Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
