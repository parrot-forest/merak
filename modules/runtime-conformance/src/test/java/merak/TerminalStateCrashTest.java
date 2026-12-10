package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.*;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

/** 终态状态对账真实子JVM/JDBC强杀，验证数据与outbox的同一提交。 */
@Timeout(30)
public class TerminalStateCrashTest {
    @TempDir Path directory;

    private static JdbcDataSource source(String url) {
        var data = new JdbcDataSource();
        data.setURL(url);
        return data;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void terminalStateAndAuditSurviveExactlyTheConfirmedTransaction(boolean after)
            throws Exception {
        String url =
                "jdbc:h2:file:"
                        + directory.resolve("run")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
        var graphs = new GraphRegistry();
        final StoredRun original;
        final long sequence;
        try (var store = new JdbcRunStore(source(url));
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
            assertTrue(handle.await().isSucceed());
            original = store.load(handle.id()).orElseThrow();
            sequence = handle.events().lastSequence();
        }
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                url,
                                directory.toString(),
                                original.runId().toString(),
                                Boolean.toString(after))
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var marker = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            while (!Files.exists(marker) && process.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            try (var store = new JdbcRunStore(source(url));
                    var engine =
                            MerakEngine.createAndStart(
                                    TerminalTaskStateTest.CONFIG.toBuilder()
                                            .extensions(new ExtensionRegistry())
                                            .durability(
                                                    DurabilityOptions.using(
                                                            store, new GraphRegistry()))
                                            .build())) {
                var current = store.load(original.runId()).orElseThrow();
                assertEquals(original.revision() + (after ? 1 : 0), current.revision());
                assertEquals(original.state(), current.state());
                assertEquals(original.ownerEpoch(), current.ownerEpoch());
                assertEquals(
                        original.checkpoint().get("terminal"),
                        current.checkpoint().get("terminal"));
                var state =
                        engine.terminalTaskState(original.runId(), 1)
                                .read(TerminalTaskStateTest.KEY)
                                .toCompletableFuture()
                                .get();
                assertEquals(after ? 2 : 1, state.revision());
                assertEquals(
                        after ? Values.of("spent", 5L) : Values.of("reserved", 17L), state.data());
                var outbox = store.pendingEvents(original.runId(), sequence, 8);
                assertEquals(after ? 1 : 0, outbox.size());
                if (after) assertEquals(sequence + 1, outbox.get(0).sequence());
                assertEquals(
                        DurabilityException.Reason.TERMINAL_RUN,
                        TerminalTaskStateTest.failure(engine.resume(original.runId())).reason());
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[1]);
        var base = source(args[0]);
        var writing = new ThreadLocal<Boolean>();
        var data =
                (DataSource)
                        Proxy.newProxyInstance(
                                TerminalStateCrashTest.class.getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, parameters) -> {
                                    var result = invoke(base, method, parameters);
                                    if (!(result instanceof Connection connection)) return result;
                                    return Proxy.newProxyInstance(
                                            TerminalStateCrashTest.class.getClassLoader(),
                                            new Class<?>[] {Connection.class},
                                            (ignored, call, values) -> {
                                                if (call.getName().equals("commit")
                                                        && Boolean.TRUE.equals(writing.get())) {
                                                    if (Boolean.parseBoolean(args[3]))
                                                        invoke(connection, call, values);
                                                    Files.writeString(
                                                            directory.resolve("boundary.tmp"),
                                                            "reconciliation");
                                                    Files.move(
                                                            directory.resolve("boundary.tmp"),
                                                            directory.resolve("boundary"),
                                                            StandardCopyOption.ATOMIC_MOVE);
                                                    new CountDownLatch(1).await();
                                                }
                                                return invoke(connection, call, values);
                                            });
                                });
        try (var store = new Store(new JdbcRunStore(data), writing);
                var engine =
                        MerakEngine.createAndStart(
                                TerminalTaskStateTest.CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, new GraphRegistry()))
                                        .build())) {
            engine.terminalTaskState(UUID.fromString(args[2]), 1)
                    .compareAndSet(TerminalTaskStateTest.KEY, 1, Values.of("spent", 5L))
                    .toCompletableFuture()
                    .get(20, TimeUnit.SECONDS);
        }
    }

    private record Store(JdbcRunStore delegate, ThreadLocal<Boolean> writing) implements RunStore {
        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun run) {
            return delegate.create(run);
        }

        @Override
        public Optional<StoredRun> load(UUID id) {
            return delegate.load(id);
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            return delegate.claim(id, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            return delegate.commit(commit);
        }

        @Override
        public boolean supportsTerminalStateReconciliation() {
            return true;
        }

        @Override
        public WriteResult reconcile(StateReconciliation value) {
            writing.set(true);
            try {
                return delegate.reconcile(value);
            } finally {
                writing.remove();
            }
        }

        @Override
        public boolean hasReceived(UUID id, UUID event) {
            return delegate.hasReceived(id, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID id, long after, int limit) {
            return delegate.pendingEvents(id, after, limit);
        }

        @Override
        public boolean acknowledge(UUID id, long epoch, UUID event) {
            return delegate.acknowledge(id, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID id, long epoch, long through, int limit) {
            return delegate.pruneAcknowledged(id, epoch, through, limit);
        }

        @Override
        public void close() {
            delegate.close();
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
