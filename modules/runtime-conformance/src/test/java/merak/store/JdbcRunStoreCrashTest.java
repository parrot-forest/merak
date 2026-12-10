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
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

/** 生产RunStore在真实文件与子JVM边界的验证，尚不等于运行时恢复矩阵。 */
@Timeout(30)
public class JdbcRunStoreCrashTest {
    @TempDir Path directory;

    private static JdbcDataSource source(String url) {
        var source = new JdbcDataSource();
        source.setURL(url);
        return source;
    }

    private static StoredRun initial(UUID id) {
        var created = Instant.parse("2026-11-29T03:00:00.123456789Z");
        return new StoredRun(
                id,
                0,
                1,
                new GraphReference("graph", "1", 1, "a".repeat(64), "handlers.1"),
                new TaskReference("merak.checkpoint", "1"),
                created,
                Optional.of(created.plusSeconds(60)),
                RunState.RUNNING,
                false,
                Values.of("step", 0));
    }

    private static StoredRun next(StoredRun old) {
        return new StoredRun(
                old.runId(),
                old.revision() + 1,
                old.ownerEpoch(),
                old.graph(),
                old.codec(),
                old.createdAt(),
                old.deadline(),
                old.state(),
                old.suspended(),
                Values.of("step", 1));
    }

    private static StoreCommit commit(StoredRun old, UUID event, UUID receipt) {
        var next = next(old);
        return new StoreCommit(
                old.revision(),
                next,
                List.of(
                        new StoredEvent(
                                event,
                                old.runId(),
                                1,
                                next.revision(),
                                "COMMITTED",
                                Values.of("step", 1))),
                Set.of(receipt));
    }

    @ParameterizedTest
    @CsvSource({
        "create,before",
        "create,after",
        "claim,before",
        "claim,after",
        "commit,before",
        "commit,after",
        "ack,before",
        "ack,after",
        "prune,before",
        "prune,after"
    })
    void forceKilledStoreWriterRecoversExactlyItsCommittedTransaction(
            String action, String boundary) throws Exception {
        var id = UUID.randomUUID();
        var event = UUID.randomUUID();
        var receipt = UUID.randomUUID();
        var original = initial(id);
        String url =
                "jdbc:h2:file:"
                        + directory.resolve("store")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
        try (var store = new JdbcRunStore(source(url))) {
            store.initialize();
            if (!action.equals("create")) assertTrue(store.create(original));
            if (action.equals("ack") || action.equals("prune"))
                assertEquals(
                        RunStore.WriteResult.APPLIED,
                        store.commit(commit(original, event, receipt)));
            if (action.equals("prune")) assertTrue(store.acknowledge(id, 1, event));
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
                                event.toString(),
                                receipt.toString())
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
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
            assertEquals("STORE_BOUNDARY", line.get(12, TimeUnit.SECONDS));
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            boolean applied = boundary.equals("after");
            try (var recovered = new JdbcRunStore(source(url))) {
                recovered.initialize();
                var loaded = recovered.load(id);
                if (action.equals("create")) {
                    assertEquals(applied, loaded.isPresent());
                    if (applied) assertEquals(original, loaded.orElseThrow());
                    return;
                }
                var current = loaded.orElseThrow();
                assertEquals(original.deadline(), current.deadline());
                switch (action) {
                    case "claim" -> {
                        assertEquals(applied ? 1 : 0, current.revision());
                        assertEquals(applied ? 2 : 1, current.ownerEpoch());
                        assertEquals(original.checkpoint(), current.checkpoint());
                        if (applied) {
                            var stale =
                                    new StoredRun(
                                            id,
                                            current.revision() + 1,
                                            1,
                                            current.graph(),
                                            current.codec(),
                                            current.createdAt(),
                                            current.deadline(),
                                            current.state(),
                                            false,
                                            Values.empty());
                            assertEquals(
                                    RunStore.WriteResult.CONFLICT,
                                    recovered.commit(
                                            new StoreCommit(
                                                    current.revision(),
                                                    stale,
                                                    List.of(),
                                                    Set.of())));
                        }
                    }
                    case "commit" -> {
                        assertEquals(applied ? next(original) : original, current);
                        assertEquals(applied, recovered.hasReceived(id, receipt));
                        assertEquals(applied ? 1 : 0, recovered.pendingEvents(id, 0, 1).size());
                        if (applied)
                            assertEquals(
                                    RunStore.WriteResult.CONFLICT,
                                    recovered.commit(commit(original, event, receipt)));
                    }
                    case "ack" -> {
                        assertEquals(1, current.revision());
                        assertTrue(recovered.hasReceived(id, receipt));
                        assertEquals(applied ? 0 : 1, recovered.pendingEvents(id, 0, 1).size());
                    }
                    case "prune" -> {
                        assertEquals(1, current.revision());
                        assertTrue(recovered.hasReceived(id, receipt));
                        assertTrue(recovered.pendingEvents(id, 0, 1).isEmpty());
                        assertEquals(applied ? 0 : 1, recovered.pruneAcknowledged(id, 1, 1, 1));
                        var candidate = next(current);
                        var duplicate =
                                new StoredEvent(
                                        event,
                                        id,
                                        2,
                                        candidate.revision(),
                                        "REUSED_ID",
                                        Values.empty());
                        assertEquals(
                                RunStore.WriteResult.DUPLICATE_EVENT,
                                recovered.commit(
                                        new StoreCommit(
                                                current.revision(),
                                                candidate,
                                                List.of(duplicate),
                                                Set.of())));
                    }
                    default -> fail(action);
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
        var armed = new java.util.concurrent.atomic.AtomicBoolean(false);
        var gated =
                (DataSource)
                        Proxy.newProxyInstance(
                                JdbcRunStoreCrashTest.class.getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, parameters) -> {
                                    Object result = invoke(source, method, parameters);
                                    if (!(result instanceof Connection connection)) return result;
                                    return Proxy.newProxyInstance(
                                            JdbcRunStoreCrashTest.class.getClassLoader(),
                                            new Class<?>[] {Connection.class},
                                            (ignored, operation, values) -> {
                                                if (armed.get()
                                                        && operation.getName().equals("commit")) {
                                                    if (args[3].equals("after"))
                                                        invoke(connection, operation, values);
                                                    System.out.println("STORE_BOUNDARY");
                                                    System.out.flush();
                                                    new CountDownLatch(1).await();
                                                }
                                                return invoke(connection, operation, values);
                                            });
                                });
        try (var store = new JdbcRunStore(gated)) {
            store.initialize();
            armed.set(true);
            var id = UUID.fromString(args[1]);
            var event = UUID.fromString(args[4]);
            var receipt = UUID.fromString(args[5]);
            switch (args[2]) {
                case "create" -> store.create(initial(id));
                case "claim" -> store.claim(id, 0, 1);
                case "commit" -> store.commit(commit(initial(id), event, receipt));
                case "ack" -> store.acknowledge(id, 1, event);
                case "prune" -> store.pruneAcknowledged(id, 1, 1, 1);
                default -> throw new IllegalArgumentException("Unknown action");
            }
        }
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
