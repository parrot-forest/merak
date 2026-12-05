package merak.store;

import merak.api.*;
import merak.graph.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.io.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

/** 真实文件库、真实SIGKILL：迁移DDL与marker、归档准备和退休两阶段的提交边界。 */
@Timeout(35)
public class JdbcRunRetentionCrashTest {
    @TempDir Path directory;
    private static final Instant NOW = Instant.parse("2026-11-30T04:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private static JdbcDataSource source(String url) {
        var source = new JdbcDataSource();
        source.setURL(url);
        return source;
    }

    private static JdbcRunStore store(DataSource source) {
        var store = new JdbcRunStore(source, StoreLimits.defaults(), CLOCK);
        store.initialize();
        return store;
    }

    private static StoredRun run(UUID id) {
        return new StoredRun(
                id,
                0,
                1,
                new GraphReference("graph", "1", 1, "a".repeat(64), "handler"),
                new TaskReference("codec", "1"),
                NOW.minusSeconds(60),
                Optional.empty(),
                RunState.SUCCEEDED,
                false,
                Values.of("saved", 42L));
    }

    private static void sql(JdbcDataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static long count(JdbcDataSource source, String table) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT COUNT(*) FROM " + table)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "migrate,before",
        "migrate,after",
        "prepare,before",
        "prepare,after",
        "begin,before",
        "begin,after",
        "finish,before",
        "finish,after"
    })
    void forceKilledMaintenanceResumesWithoutReplayingOrResurrecting(String action, String boundary)
            throws Exception {
        var id = UUID.randomUUID();
        var run = run(id);
        String url =
                "jdbc:h2:file:"
                        + directory.resolve("store")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
        var source = source(url);
        var archiveFile = directory.resolve("archive.zip");
        String digest = "";
        try (var store = store(source)) {
            if (action.equals("begin") || action.equals("finish")) {
                var event = new StoredEvent(UUID.randomUUID(), id, 3, 0, "DONE", Values.empty());
                store.commit(StoreCommit.initial(run, List.of(event), Set.of()));
                store.acknowledge(id, 1, event.eventId());
                var archive = store.prepareArchive(id, 0, 1).orElseThrow();
                Files.write(archiveFile, archive.encoded(), StandardOpenOption.CREATE_NEW);
                digest = archive.receipt().archiveSha256();
                assertEquals(
                        archive.receipt(),
                        RunArchive.read(Files.readAllBytes(archiveFile), digest, 1_048_576)
                                .receipt());
                if (action.equals("finish"))
                    assertEquals(
                            RunRetirement.Status.IN_PROGRESS,
                            store.retire(archive.receipt(), NOW, 1).status());
            } else store.create(run);
        }
        if (action.equals("migrate") || action.equals("prepare")) {
            sql(source, "DROP TABLE merak_lifecycle");
            sql(source, "UPDATE merak_schema SET format_version=1");
        }
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                url,
                                id.toString(),
                                action,
                                boundary,
                                archiveFile.toString(),
                                digest)
                        .redirectErrorStream(true)
                        .start();
        try {
            var line =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return new BufferedReader(
                                                    new InputStreamReader(process.getInputStream()))
                                            .readLine();
                                } catch (IOException failure) {
                                    throw new UncheckedIOException(failure);
                                }
                            });
            assertEquals("MAINTENANCE_BOUNDARY", line.get(15, TimeUnit.SECONDS));
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            boolean after = boundary.equals("after");
            if (action.equals("migrate")) {
                try (var connection = source.getConnection();
                        var statement = connection.createStatement();
                        var rows =
                                statement.executeQuery("SELECT format_version FROM merak_schema")) {
                    assertTrue(rows.next());
                    assertEquals(after ? 2 : 1, rows.getInt(1));
                }
            }
            try (var reopened = store(source)) {
                if (action.equals("prepare"))
                    assertEquals(after ? 1 : 0, count(source, "merak_lifecycle"));
                if (action.equals("migrate") || action.equals("prepare")) {
                    assertEquals(run, reopened.load(id).orElseThrow());
                    assertEquals(NOW, reopened.prepareArchive(id, 0, 1).orElseThrow().touchedAt());
                    assertFalse(reopened.isRetired(id));
                } else {
                    var archive =
                            RunArchive.read(Files.readAllBytes(archiveFile), digest, 1_048_576);
                    var receipt = archive.receipt();
                    if (action.equals("begin")) {
                        assertEquals(after, reopened.isRetired(id));
                        assertEquals(after ? 0 : 1, count(source, "merak_outbox"));
                        assertEquals(1, count(source, "merak_received"));
                    } else {
                        assertTrue(reopened.isRetired(id));
                        assertEquals(!after, reopened.load(id).isPresent());
                        assertEquals(after ? 0 : 1, count(source, "merak_received"));
                    }
                    assertFalse(reopened.create(run));
                    RunRetirement step;
                    do {
                        step = reopened.retire(receipt, NOW, 1);
                        assertTrue(step.removedEntries() <= 1);
                    } while (step.status() == RunRetirement.Status.IN_PROGRESS);
                    assertEquals(RunRetirement.Status.PURGED, step.status());
                    assertTrue(reopened.isRetired(id));
                    assertTrue(reopened.load(id).isEmpty());
                    assertFalse(reopened.create(run));
                    assertEquals(0, count(source, "merak_outbox"));
                    assertEquals(0, count(source, "merak_received"));
                    assertEquals(1, count(source, "merak_lifecycle"));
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
        var source = source(args[0]);
        String action = args[2], boundary = args[3];
        var armed = new AtomicBoolean(action.equals("migrate"));
        var gated =
                (DataSource)
                        Proxy.newProxyInstance(
                                JdbcRunRetentionCrashTest.class.getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, parameters) -> {
                                    Object result = invoke(source, method, parameters);
                                    if (!(result instanceof Connection connection)) return result;
                                    return Proxy.newProxyInstance(
                                            JdbcRunRetentionCrashTest.class.getClassLoader(),
                                            new Class<?>[] {Connection.class},
                                            (ignored, operation, values) -> {
                                                if (armed.get()
                                                        && !action.equals("migrate")
                                                        && operation.getName().equals("commit")) {
                                                    if (boundary.equals("after"))
                                                        invoke(connection, operation, values);
                                                    pause();
                                                }
                                                Object value =
                                                        invoke(connection, operation, values);
                                                if (action.equals("migrate")
                                                        && operation
                                                                .getName()
                                                                .equals("prepareStatement")
                                                        && ((String) values[0])
                                                                .startsWith(
                                                                        "UPDATE merak_schema SET format_version=2")) {
                                                    var statement = (PreparedStatement) value;
                                                    return Proxy.newProxyInstance(
                                                            JdbcRunRetentionCrashTest.class
                                                                    .getClassLoader(),
                                                            new Class<?>[] {
                                                                PreparedStatement.class
                                                            },
                                                            (unused, call, arguments) -> {
                                                                if (call.getName()
                                                                        .equals("execute")) {
                                                                    if (boundary.equals("after"))
                                                                        invoke(
                                                                                statement, call,
                                                                                arguments);
                                                                    pause();
                                                                }
                                                                return invoke(
                                                                        statement, call, arguments);
                                                            });
                                                }
                                                return value;
                                            });
                                });
        try (var store = store(gated)) {
            armed.set(true);
            var id = UUID.fromString(args[1]);
            if (action.equals("prepare")) store.prepareArchive(id, 0, 1);
            else if (!action.equals("migrate"))
                store.retire(
                        RunArchive.read(Files.readAllBytes(Path.of(args[4])), args[5], 1_048_576)
                                .receipt(),
                        NOW,
                        1);
        }
    }

    private static void pause() throws InterruptedException {
        System.out.println("MAINTENANCE_BOUNDARY");
        System.out.flush();
        new CountDownLatch(1).await();
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
