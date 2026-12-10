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
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

/** 真实引擎/文件库；按checkpoint选事务，在JDBC提交前后强杀，不合成恢复状态。 */
@Timeout(40)
public class DurableAsyncRecoveryCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();

    private record Fixture(
            GraphRegistry graphs,
            MerakJob job,
            AtomicReference<CompletableFuture<TaskOutcome>> response) {}

    private static JdbcDataSource source(String url) {
        var data = new JdbcDataSource();
        data.setURL(url);
        return data;
    }

    private static long called(Path directory, String name, AttemptIdentity attempt) {
        try {
            var path = directory.resolve(name + ".calls");
            Files.writeString(
                    path,
                    attempt.number() + "|" + attempt.ownerEpoch() + "|" + attempt.id() + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
            return Files.readAllLines(path).size();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static TaskBinding bind(
            TaskRegistry registry, String name, java.util.function.Function<Values, Task> factory) {
        var reference = new TaskReference(name, "1");
        return registry.registerVersion(
                        new TaskDescriptor(
                                reference,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        factory)
                .bind(reference, Values.empty());
    }

    private static NodeExecutionPolicy policy(boolean retry, Duration backoff) {
        return new NodeExecutionPolicy(
                Duration.ZERO,
                Duration.ZERO,
                retry
                        ? new RetryPolicy(
                                3,
                                backoff,
                                backoff,
                                1,
                                0,
                                Duration.ofSeconds(30),
                                Set.of(RetryPolicy.FailureKind.TRANSIENT))
                        : RetryPolicy.none(),
                null);
    }

    private static Fixture fixture(Path directory, String phase, boolean restored) {
        var tasks = new TaskRegistry();
        var response = new AtomicReference<CompletableFuture<TaskOutcome>>();
        var seed =
                bind(
                        tasks,
                        "seed",
                        ignored ->
                                context -> {
                                    called(
                                            directory,
                                            "seed",
                                            context.attemptIdentity().orElseThrow());
                                    context.setResult("saved", 7);
                                });
        var tail =
                bind(
                        tasks,
                        "tail",
                        ignored ->
                                context -> {
                                    called(
                                            directory,
                                            "tail",
                                            context.attemptIdentity().orElseThrow());
                                    context.setResult("answer", 42);
                                });
        var builder = ActorAgentGraph.builder().node("seed", List.of(), seed);
        if (phase.startsWith("async")) {
            boolean write = phase.contains("write");
            var reference = new TaskReference("work", "1");
            var binding =
                    tasks.registerVersion(
                                    new TaskDescriptor(
                                            reference,
                                            ConfigurationSchema.anyObject(),
                                            write
                                                    ? TaskDescriptor.Effect.WRITE
                                                    : TaskDescriptor.Effect.READ_ONLY,
                                            write
                                                    ? TaskDescriptor.Recovery.IDEMPOTENT
                                                    : TaskDescriptor.Recovery.REPLAY_SAFE,
                                            merak.graph.TaskDescriptor.StopContract.NONE),
                                    ignored ->
                                            (AsyncTask)
                                                    context -> {
                                                        called(
                                                                directory,
                                                                "work",
                                                                context.attemptIdentity());
                                                        if (restored)
                                                            return CompletableFuture
                                                                    .completedFuture(
                                                                            TaskOutcome.result(
                                                                                    Values.of(
                                                                                            "value",
                                                                                            42)));
                                                        var stage =
                                                                new CompletableFuture<
                                                                        TaskOutcome>();
                                                        response.set(stage);
                                                        return stage;
                                                    })
                            .bind(reference, Values.empty());
            var policy = policy(!phase.contains("exhausted"), Duration.ZERO);
            if (phase.contains("expired"))
                policy =
                        new NodeExecutionPolicy(
                                Duration.ofSeconds(3), Duration.ZERO, policy.retry(), null);
            builder.policyNode("work", List.of("seed"), policy, binding);
        } else if (phase.startsWith("retry")) {
            var binding =
                    bind(
                            tasks,
                            "work",
                            ignored ->
                                    (AsyncTask)
                                            context ->
                                                    called(
                                                                            directory,
                                                                            "work",
                                                                            context
                                                                                    .attemptIdentity())
                                                                    == 1
                                                            ? CompletableFuture.failedFuture(
                                                                    new RetryableTaskException(
                                                                            "synthetic transient failure"))
                                                            : CompletableFuture.completedFuture(
                                                                    TaskOutcome.result(
                                                                            Values.of(
                                                                                    "value", 42))));
            var policy = policy(true, Duration.ofMillis(800));
            if (phase.contains("expired"))
                policy =
                        new NodeExecutionPolicy(
                                Duration.ZERO,
                                Duration.ZERO,
                                new RetryPolicy(
                                        3,
                                        Duration.ofMillis(800),
                                        Duration.ofMillis(800),
                                        1,
                                        0,
                                        Duration.ofSeconds(3),
                                        Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                                null);
            builder.policyNode("work", List.of("seed"), policy, binding);
        } else if (phase.startsWith("fanout")) {
            var child =
                    bind(
                            tasks,
                            "child",
                            ignored ->
                                    context -> {
                                        int ordinal =
                                                context.parameters()
                                                        .require("ordinal", Integer.class);
                                        called(
                                                directory,
                                                "child" + ordinal,
                                                context.attemptIdentity().orElseThrow());
                                        if (phase.contains("fail") && ordinal == 1)
                                            throw new IllegalStateException(
                                                    "synthetic child failure");
                                        context.setResult("ordinal", ordinal);
                                    });
            var body =
                    ActorAgentGraph.builder()
                            .policyNode("child", List.of(), policy(true, Duration.ZERO), child)
                            .build();
            var definition =
                    new FanOutDefinition(
                            "items",
                            body,
                            new FanOutLimits(2, 10, 3, 1, 16000, 64000),
                            phase.contains("collect")
                                    ? FanOutDefinition.FailurePolicy.COLLECT_ALL
                                    : FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            var work =
                    bind(
                            tasks,
                            "work",
                            ignored ->
                                    context -> {
                                        called(
                                                directory,
                                                "work",
                                                context.attemptIdentity().orElseThrow());
                                        context.setResult("local", 11);
                                        context.requestFanOut(
                                                new FanOutRequest(
                                                        "items",
                                                        phase.contains("empty")
                                                                ? List.of()
                                                                : List.of(
                                                                        new FanOutItem(
                                                                                "a",
                                                                                Values.of(
                                                                                        "ordinal",
                                                                                        0)),
                                                                        new FanOutItem(
                                                                                "b",
                                                                                Values.of(
                                                                                        "ordinal",
                                                                                        1)))));
                                    });
            builder.expandingNode(
                    "work",
                    List.of("seed"),
                    NodeBindings.none(),
                    policy(true, Duration.ZERO),
                    NodeControls.defaults(),
                    Map.of(definition.name(), definition),
                    work);
        } else {
            var child =
                    bind(
                            tasks,
                            "round",
                            ignored ->
                                    context -> {
                                        int n =
                                                context.parameters().require("n", Integer.class)
                                                        + 1;
                                        called(
                                                directory,
                                                "round" + n,
                                                context.attemptIdentity().orElseThrow());
                                        var step =
                                                n == 3
                                                        ? LoopStep.finish(
                                                                Values.of("n", n),
                                                                Values.of("value", 42))
                                                        : LoopStep.next(Values.of("n", n));
                                        step.toValues().asMap().forEach(context::setResult);
                                    });
            var body =
                    ActorAgentGraph.builder()
                            .policyNode("round", List.of(), policy(true, Duration.ZERO), child)
                            .build();
            var definition =
                    new LoopDefinition(
                            "rounds", body, new LoopLimits(4, 10, 3, 16000, 2, 16000, 64000));
            var work =
                    bind(
                            tasks,
                            "work",
                            ignored ->
                                    context -> {
                                        called(
                                                directory,
                                                "work",
                                                context.attemptIdentity().orElseThrow());
                                        context.setResult("local", 11);
                                        context.requestLoop(
                                                new LoopRequest(
                                                        "rounds",
                                                        Values.of("n", 0),
                                                        java.util.Optional.empty()));
                                    });
            builder.dynamicNode(
                    "work",
                    List.of("seed"),
                    NodeBindings.none(),
                    policy(true, Duration.ZERO),
                    NodeControls.defaults(),
                    Map.of(),
                    Map.of(definition.name(), definition),
                    work);
        }
        var graph =
                builder.policyNode("tail", List.of("work"), policy(true, Duration.ZERO), tail)
                        .build();
        var graphs = new GraphRegistry();
        return new Fixture(
                graphs,
                MerakJob.of(
                                "async-crash",
                                graphs.publish("async-crash", "1", "handlers.1", graph, null)
                                        .graph())
                        .withTimeout(Duration.ofSeconds(50)),
                response);
    }

    private static Map<?, ?> owner(StoredRun run) {
        return run.checkpoint().require("owner", Map.class);
    }

    private static Map<?, ?> work(StoredRun run) {
        for (var raw : (List<?>) owner(run).get("scopes")) {
            var scope = (Map<?, ?>) raw;
            if (scope.get("path").equals("/"))
                return (Map<?, ?>)
                        ((Map<?, ?>) ((Map<?, ?>) scope.get("coordinator")).get("nodes"))
                                .get("work");
        }
        throw new AssertionError("Missing root scope");
    }

    private static boolean selected(StoredRun run, String phase) {
        String state = (String) work(run).get("state");
        long attempts = ((Number) work(run).get("attempts")).longValue();
        if (phase.startsWith("async"))
            return state.equals(phase.endsWith("completed") ? "SUCCEEDED" : "ASYNC_WAIT");
        if (phase.equals("retry-wait") || phase.equals("retry-budget-expired"))
            return state.equals("RETRY_WAIT");
        if (phase.equals("retry-dispatched")) return state.equals("QUEUED") && attempts == 2;
        return !((List<?>) owner(run).get("pending")).isEmpty();
    }

    private int calls(String name) throws IOException {
        var path = directory.resolve(name + ".calls");
        return Files.exists(path) ? Files.readAllLines(path).size() : 0;
    }

    @ParameterizedTest
    @CsvSource({
        "async-read-wait,before",
        "async-read-wait,after",
        "async-write-wait,before",
        "async-write-wait,after",
        "async-read-completed,before",
        "async-read-completed,after",
        "async-write-completed,before",
        "async-write-completed,after",
        "async-read-exhausted,before",
        "async-read-exhausted,after",
        "retry-wait,before",
        "retry-wait,after",
        "retry-dispatched,before",
        "retry-dispatched,after",
        "fanout-pending,before",
        "fanout-pending,after",
        "fanout-empty-pending,before",
        "fanout-empty-pending,after",
        "fanout-fail-pending,before",
        "fanout-fail-pending,after",
        "fanout-collect-fail-pending,before",
        "fanout-collect-fail-pending,after",
        "loop-pending,before",
        "loop-pending,after",
        "async-attempt-expired,before",
        "async-attempt-expired,after",
        "retry-budget-expired,before",
        "retry-budget-expired,after"
    })
    void actualCheckpointAndAttemptsSurviveForcedProcessDeath(String phase, String boundary)
            throws Exception {
        String url =
                "jdbc:h2:file:"
                        + directory.resolve("run")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                url,
                                directory.toString(),
                                phase,
                                boundary)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var gate = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(18);
            while (!Files.exists(gate) && process.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(gate),
                    () -> {
                        try {
                            return "Missing "
                                    + phase
                                    + "/"
                                    + boundary
                                    + " boundary: "
                                    + Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var mark = Files.readAllLines(gate);
            UUID id = UUID.fromString(mark.get(0));
            long candidateRevision = Long.parseLong(mark.get(1));
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            boolean after = boundary.equals("after");
            var fixture = fixture(directory, phase, true);
            try (var store = new JdbcRunStore(source(url))) {
                store.initialize();
                var stored = store.load(id).orElseThrow();
                assertEquals(candidateRevision - (after ? 0 : 1), stored.revision());
                assertEquals(after, selected(stored, phase));
                assertEquals(1, calls("seed"));
                assertEquals(1, calls("work"));
                assertEquals(0, calls("tail"));
                journalMatchesOutbox(store, stored);
                if (phase.endsWith("pending") && after) {
                    assertEquals(1, ((List<?>) owner(stored).get("pending")).size());
                    assertTrue(((List<?>) owner(stored).get("controls")).isEmpty());
                }
                if (phase.equals("retry-wait") && after)
                    assertEquals(1, ((List<?>) owner(stored).get("retries")).size());
                if (phase.contains("expired")) waitForOriginalClock(stored, phase);
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(10, TimeUnit.SECONDS);
                    var result = handle.await();
                    boolean failed =
                            phase.equals("fanout-fail-pending")
                                    || phase.contains("expired")
                                    || phase.contains("exhausted")
                                    || phase.contains("write")
                                            && !(phase.endsWith("completed") && after);
                    assertEquals(
                            failed ? MerakJobResult.Status.FAILED : MerakJobResult.Status.SUCCEEDED,
                            result.status(),
                            () -> String.valueOf(result.cause()));
                    assertEquals(7, result.result().get("saved", Integer.class).get());
                    if (phase.contains("write") && failed)
                        assertInstanceOf(UncertainAsyncOperationException.class, result.cause());
                    if (phase.equals("async-attempt-expired")
                            || phase.equals("retry-budget-expired") && after)
                        assertEquals(
                                phase.startsWith("retry")
                                        ? AttemptTimeoutException.Phase.RETRY_BUDGET
                                        : AttemptTimeoutException.Phase.EXECUTION,
                                assertInstanceOf(AttemptTimeoutException.class, result.cause())
                                        .phase());
                    // 失败尚未提交时，已结束attempt可保留中断原因；关键是预算到期后不发起任何新尝试。
                    if (phase.equals("retry-budget-expired") && !after)
                        assertTrue(
                                result.cause() instanceof RetryableTaskException
                                        || result.cause() instanceof AttemptTimeoutException);
                    if (!failed)
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(failed ? 0 : 1, calls("tail"));
                    var finalRun = store.load(id).orElseThrow();
                    assertEquals(stored.ownerEpoch() + 1, finalRun.ownerEpoch());
                    assertEquals(stored.deadline(), finalRun.deadline());
                    assertEquals(failed ? RunState.FAILED : RunState.SUCCEEDED, finalRun.state());
                    journalMatchesOutbox(store, finalRun);
                    long expectedAttempts =
                            phase.contains("expired")
                                    ? 1
                                    : phase.startsWith("retry")
                                            ? phase.equals("retry-dispatched") && after ? 3 : 2
                                            : phase.startsWith("async")
                                                    ? failed || phase.endsWith("completed") && after
                                                            ? 1
                                                            : 2
                                                    : phase.contains("empty") && !after ? 2 : 1;
                    assertEquals(
                            expectedAttempts, handle.nodeSnapshots().get("work").attemptsStarted());
                    int expectedCalls =
                            !phase.contains("expired")
                                            && (phase.startsWith("retry")
                                                    || phase.startsWith("async")
                                                            && !failed
                                                            && !(phase.endsWith("completed")
                                                                    && after)
                                                    || phase.contains("empty") && !after)
                                    ? 2
                                    : 1;
                    assertEquals(expectedCalls, calls("work"));
                    if (phase.startsWith("fanout") && !phase.contains("empty")) {
                        assertEquals(1, calls("child0"));
                        assertEquals(after ? 1 : 2, calls("child1"));
                        if (!failed) {
                            var aggregate = FanOutResult.from(result.outputs().get("work"));
                            assertEquals(
                                    List.of("a", "b"),
                                    aggregate.items().stream()
                                            .map(FanOutResult.Item::key)
                                            .toList());
                            assertEquals(
                                    0,
                                    aggregate
                                            .items()
                                            .get(0)
                                            .result()
                                            .require("ordinal", Integer.class));
                            assertEquals(
                                    phase.contains("collect") ? 1 : 0, aggregate.failedChildren());
                        }
                    } else if (phase.contains("empty"))
                        assertTrue(
                                FanOutResult.from(result.outputs().get("work")).items().isEmpty());
                    else if (phase.startsWith("loop")) {
                        assertEquals(1, calls("round1"));
                        assertEquals(1, calls("round2"));
                        assertEquals(after ? 1 : 2, calls("round3"));
                        var aggregate = LoopResult.from(result.outputs().get("work"));
                        assertEquals(3, aggregate.iterations());
                        assertEquals(1, aggregate.droppedHistory());
                        assertEquals(
                                List.of(2, 3),
                                aggregate.history().stream()
                                        .map(LoopResult.Iteration::number)
                                        .toList());
                        assertEquals(42, aggregate.output().require("value", Integer.class));
                    }
                    assertEquals(1, calls("seed"));
                    released(engine);
                }
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    private static void waitForOriginalClock(StoredRun stored, String phase) throws Exception {
        Map<?, ?> clock = null;
        if (phase.startsWith("retry")) {
            for (var raw : (List<?>) owner(stored).get("retryClocks")) {
                var row = (Map<?, ?>) raw;
                if (((Map<?, ?>) row.get("node")).get("nodeId").equals("work"))
                    clock = (Map<?, ?>) row.get("deadline");
            }
        } else
            for (var raw : (List<?>) owner(stored).get("active")) {
                var row = (Map<?, ?>) raw;
                var attempt = (Map<?, ?>) ((Map<?, ?>) row.get("activation")).get("attempt");
                if (((Map<?, ?>) attempt.get("node")).get("nodeId").equals("work"))
                    clock = (Map<?, ?>) ((Map<?, ?>) row.get("deadline")).get("phaseDeadline");
            }
        assertNotNull(clock);
        assertEquals(Boolean.TRUE, clock.get("limited"));
        var expires = Instant.parse((String) ((List<?>) clock.get("expiresAt")).get(0));
        assertTrue(Duration.between(Instant.now(), expires).compareTo(Duration.ofSeconds(4)) < 0);
        while (!Instant.now().isAfter(expires.plusMillis(10))) Thread.sleep(10);
    }

    private static void journalMatchesOutbox(JdbcRunStore store, StoredRun run) {
        long cursor = 0;
        List<StoredEvent> page;
        do {
            page = store.pendingEvents(run.runId(), cursor, 128);
            if (!page.isEmpty()) cursor = page.get(page.size() - 1).sequence();
        } while (!page.isEmpty());
        assertEquals(
                ((Number) ((Map<?, ?>) owner(run).get("journal")).get("sequence")).longValue(),
                cursor);
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (engine.activeJobCount() != 0 && System.nanoTime() < until) Thread.sleep(2);
        assertEquals(0, engine.activeJobCount());
        var resources = engine.resourceStatistics();
        assertEquals(0, resources.admittedNodes());
        assertEquals(0, resources.retainedAttemptRecords());
        assertEquals(0, resources.reservedNodeCells());
        assertEquals(0, resources.activeEventWaits());
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[1]);
        String phase = args[2];
        boolean before = args[3].equals("before");
        var fixture = fixture(directory, phase, false);
        var active = new ThreadLocal<StoreCommit>();
        var base = source(args[0]);
        var data =
                (DataSource)
                        Proxy.newProxyInstance(
                                DurableAsyncRecoveryCrashTest.class.getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, parameters) -> {
                                    Object result = invoke(base, method, parameters);
                                    if (!(result instanceof Connection connection)) return result;
                                    return Proxy.newProxyInstance(
                                            DurableAsyncRecoveryCrashTest.class.getClassLoader(),
                                            new Class<?>[] {Connection.class},
                                            (ignored, call, values) -> {
                                                var commit = active.get();
                                                if (call.getName().equals("commit")
                                                        && commit != null
                                                        && selected(commit.next(), phase)) {
                                                    if (!before) invoke(connection, call, values);
                                                    Files.writeString(
                                                            directory.resolve("boundary.tmp"),
                                                            commit.next().runId()
                                                                    + "\n"
                                                                    + commit.next().revision()
                                                                    + "\n");
                                                    Files.move(
                                                            directory.resolve("boundary.tmp"),
                                                            directory.resolve("boundary"),
                                                            StandardCopyOption.ATOMIC_MOVE);
                                                    new CountDownLatch(1).await();
                                                }
                                                return invoke(connection, call, values);
                                            });
                                });
        try (var store = new GatedStore(new JdbcRunStore(data), active, phase, fixture.response());
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            engine.submitDurable(fixture.job()).toCompletableFuture().get(20, TimeUnit.SECONDS);
            new CountDownLatch(1).await();
        }
    }

    private static final class GatedStore implements RunStore {
        final JdbcRunStore delegate;
        final ThreadLocal<StoreCommit> active;
        final String phase;
        final AtomicReference<CompletableFuture<TaskOutcome>> response;

        GatedStore(
                JdbcRunStore delegate,
                ThreadLocal<StoreCommit> active,
                String phase,
                AtomicReference<CompletableFuture<TaskOutcome>> response) {
            this.delegate = delegate;
            this.active = active;
            this.phase = phase;
            this.response = response;
        }

        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun run) {
            return delegate.create(run);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            active.set(commit);
            WriteResult result;
            try {
                result = delegate.commit(commit);
            } finally {
                active.remove();
            }
            if (result == WriteResult.APPLIED
                    && phase.endsWith("completed")
                    && "ASYNC_WAIT".equals(work(commit.next()).get("state"))) {
                var stage = response.get();
                if (stage != null) stage.complete(TaskOutcome.result(Values.of("value", 42)));
            }
            return result;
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
        public boolean hasReceived(UUID id, UUID event) {
            return delegate.hasReceived(id, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID id, long cursor, int limit) {
            return delegate.pendingEvents(id, cursor, limit);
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

    private static Object invoke(Object target, Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
