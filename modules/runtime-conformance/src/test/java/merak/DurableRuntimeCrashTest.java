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
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;
import javax.sql.DataSource;
import static org.junit.jupiter.api.Assertions.*;

/** Real engine processes are killed at actual JDBC transaction boundaries. */
@Timeout(40)
public class DurableRuntimeCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();

    private record Fixture(GraphRegistry graphs, MerakJob job) {}

    private static JdbcDataSource source(String url) {
        var data = new JdbcDataSource();
        data.setURL(url);
        return data;
    }

    private static Fixture fixture(Path directory) {
        return fixture(directory, "normal");
    }

    private static Fixture fixture(Path directory, String mode) {
        var tasks = new TaskRegistry();
        for (String name : List.of("root", "wait", "next")) {
            boolean write = mode.equals("unknown-write") && name.equals("root");
            var descriptor =
                    new TaskDescriptor(
                            new TaskReference(name, "1"),
                            ConfigurationSchema.anyObject(),
                            write ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.PURE,
                            write
                                    ? TaskDescriptor.Recovery.IDEMPOTENT
                                    : TaskDescriptor.Recovery.REPLAY_SAFE,
                            merak.graph.TaskDescriptor.StopContract.NONE);
            tasks.registerVersion(
                    descriptor,
                    ignored ->
                            context -> {
                                try {
                                    Files.writeString(
                                            directory.resolve(name + ".calls"),
                                            "called\n",
                                            StandardOpenOption.CREATE,
                                            StandardOpenOption.APPEND);
                                } catch (IOException failure) {
                                    throw new UncheckedIOException(failure);
                                }
                                if (name.equals("root")) {
                                    if (mode.equals("task-state")) {
                                        var state =
                                                context.state()
                                                        .read("agent.session.v1")
                                                        .toCompletableFuture()
                                                        .get(10, TimeUnit.SECONDS);
                                        if (state.revision() == 0)
                                            assertTrue(
                                                    context.state()
                                                            .compareAndSet(
                                                                    "agent.session.v1",
                                                                    0,
                                                                    Values.of(
                                                                            "reservedTokens", 17L))
                                                            .toCompletableFuture()
                                                            .get(10, TimeUnit.SECONDS)
                                                            .applied());
                                        else
                                            assertEquals(
                                                    new TaskStateSnapshot(
                                                            1, Values.of("reservedTokens", 17L)),
                                                    state);
                                    }
                                    context.setResult("saved", 7);
                                } else if (name.equals("wait"))
                                    context.requestEventWait(
                                            new WaitRequest(
                                                    "approval",
                                                    Values.empty(),
                                                    ConfigurationSchema.anyObject(),
                                                    Duration.ofSeconds(50),
                                                    1024));
                                else context.setResult("answer", 42);
                            });
        }
        var retry =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(60),
                                Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                        null);
        if (dynamic(mode)) return dynamicFixture(directory, tasks, retry, mode);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "root",
                                List.of(),
                                retry,
                                tasks.bind(new TaskReference("root", "1"), Values.empty()))
                        .policyNode(
                                "wait",
                                List.of("root"),
                                retry,
                                tasks.bind(new TaskReference("wait", "1"), Values.empty()))
                        .policyNode(
                                "next",
                                List.of("wait"),
                                retry,
                                tasks.bind(new TaskReference("next", "1"), Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("crash", "1", "handlers.1", graph, null);
        return new Fixture(
                graphs,
                MerakJob.of("crash", published.graph()).withTimeout(Duration.ofSeconds(60)));
    }

    private static boolean dynamic(String mode) {
        return Set.of("fanout", "loop", "nested").contains(mode);
    }

    private static Fixture dynamicFixture(
            Path directory, TaskRegistry tasks, NodeExecutionPolicy retry, String mode) {
        var finish = new TaskReference("finish", "1");
        tasks.registerVersion(
                new TaskDescriptor(
                        finish,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        context -> {
                            int n = context.parameters().require("n", Integer.class) + 1;
                            if (mode.equals("fanout")) context.setResult("value", n);
                            else
                                (n == 3
                                                ? LoopStep.finish(
                                                        Values.of("n", n), Values.of("value", 42))
                                                : LoopStep.next(Values.of("n", n)))
                                        .toValues()
                                        .asMap()
                                        .forEach(context::setResult);
                        });
        var body =
                ActorAgentGraph.builder()
                        .policyNode(
                                "wait",
                                List.of(),
                                retry,
                                tasks.bind(new TaskReference("wait", "1"), Values.empty()))
                        .node("finish", List.of("wait"), tasks.bind(finish, Values.empty()))
                        .build();
        var loop =
                new LoopDefinition(
                        "rounds", body, new LoopLimits(5, 40, 8, 16000, 1, 16000, 64000));
        var start = new TaskReference("start", "1");
        tasks.registerVersion(
                new TaskDescriptor(
                        start,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        context -> {
                            try {
                                Files.writeString(
                                        directory.resolve("root.calls"),
                                        "called\n",
                                        StandardOpenOption.CREATE,
                                        StandardOpenOption.APPEND);
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                            context.setResult("saved", 7);
                            if (mode.equals("loop"))
                                context.requestLoop(
                                        new LoopRequest(
                                                "rounds",
                                                Values.of("n", 0),
                                                java.util.Optional.empty()));
                            else
                                context.requestFanOut(
                                        new FanOutRequest(
                                                "items",
                                                List.of(
                                                        new FanOutItem("a", Values.of("n", 0)),
                                                        new FanOutItem("b", Values.of("n", 0)))));
                        });
        var builder = ActorAgentGraph.builder();
        if (mode.equals("loop"))
            builder.loopNode("root", List.of(), loop, tasks.bind(start, Values.empty()));
        else {
            ActorAgentGraph child = body;
            if (mode.equals("nested")) {
                var inner = new TaskReference("inner", "1");
                tasks.registerVersion(
                        new TaskDescriptor(
                                inner,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored ->
                                context ->
                                        context.requestLoop(
                                                new LoopRequest(
                                                        "rounds",
                                                        Values.of("n", 0),
                                                        java.util.Optional.empty())));
                child =
                        ActorAgentGraph.builder()
                                .loopNode(
                                        "inner", List.of(), loop, tasks.bind(inner, Values.empty()))
                                .build();
            }
            builder.fanOutNode(
                    "root",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            child,
                            new FanOutLimits(2, 100, 8, 1, 16000, 64000),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    tasks.bind(start, Values.empty()));
        }
        var graph =
                builder.policyNode(
                                "next",
                                List.of("root"),
                                retry,
                                tasks.bind(new TaskReference("next", "1"), Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        return new Fixture(
                graphs,
                MerakJob.of(
                                "crash",
                                graphs.publish("crash", "1", "handlers.1", graph, null).graph())
                        .withTimeout(Duration.ofSeconds(60)));
    }

    private static WaitSnapshot waiting(JobHandle handle) throws Exception {
        var completion = handle.completion().toCompletableFuture();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < until) {
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst();
            if (wait.isPresent()) return wait.get();
            if (completion.isDone()) throw new IllegalStateException("Run ended before waiting");
            Thread.sleep(2);
        }
        throw new TimeoutException("Wait not committed");
    }

    @ParameterizedTest
    @CsvSource({
        "initial,before",
        "initial,after",
        "dispatch,before",
        "dispatch,after",
        "completed,before",
        "completed,after",
        "waiting,before",
        "waiting,after",
        "event,before",
        "event,after",
        "terminal,before",
        "terminal,after",
        "suspend,before",
        "suspend,after",
        "claim,before",
        "claim,after",
        "cancel,before",
        "cancel,after",
        "timeout,before",
        "timeout,after",
        "unknown-write,before",
        "unknown-write,after",
        "fanout,before",
        "fanout,after",
        "loop,before",
        "loop,after",
        "nested,before",
        "nested,after",
        "task-state,before",
        "task-state,after"
    })
    void originalEngineRecoversAfterProcessKillAtEachTransactionBoundary(
            String phase, String boundary) throws Exception {
        String url =
                "jdbc:h2:file:"
                        + directory.resolve("run")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
        var eventId = UUID.randomUUID();
        String seed = "-";
        if (phase.equals("claim")) {
            var fixture = fixture(directory, phase);
            try (var store = new JdbcRunStore(source(url));
                    var engine =
                            MerakEngine.createAndStart(
                                    CONFIG.toBuilder()
                                            .extensions(new ExtensionRegistry())
                                            .durability(
                                                    DurabilityOptions.using(
                                                            store, fixture.graphs()))
                                            .build())) {
                var handle =
                        engine.submitDurable(fixture.job())
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS);
                waiting(handle);
                engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
                seed = handle.id().toString();
            }
        }
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                url,
                                directory.toString(),
                                phase,
                                boundary,
                                eventId.toString(),
                                seed)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var reached = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(reached) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(reached),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var id = UUID.fromString(Files.readString(reached).strip());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            var fixture = fixture(directory, phase);
            try (var store =
                    new GatedStore(
                            new JdbcRunStore(source(url)),
                            new ThreadLocal<>(),
                            new java.util.concurrent.atomic.AtomicReference<>())) {
                store.initialize();
                var persisted = store.load(id);
                if (phase.equals("initial") && boundary.equals("before")) {
                    assertTrue(persisted.isEmpty());
                    assertEquals(0, calls("root"));
                    return;
                }
                var stored = persisted.orElseThrow();
                var outbox = store.pendingEvents(id, 0, 128);
                assertFalse(
                        outbox.isEmpty(),
                        "Every initial state must have its outbox in the same transaction");
                System.err.println(
                        "RECOVERING "
                                + phase
                                + " "
                                + boundary
                                + " run="
                                + id
                                + " directory="
                                + directory);
                var owner = stored.checkpoint().require("owner", Map.class);
                var journal = (Map<?, ?>) owner.get("journal");
                assertEquals(
                        ((Number) journal.get("sequence")).longValue(),
                        outbox.get(outbox.size() - 1).sequence());
                boolean eventCommitted =
                        (phase.equals("event") && boundary.equals("after"))
                                || phase.equals("terminal");
                assertEquals(eventCommitted, store.hasReceived(id, eventId));
                if (phase.equals("suspend"))
                    assertEquals(boundary.equals("after"), stored.suspended());
                if (phase.equals("claim"))
                    assertEquals(boundary.equals("after") ? 2 : 1, stored.ownerEpoch());
                if (phase.equals("task-state"))
                    assertEquals(
                            boundary.equals("after"),
                            !((Map<?, ?>) owner.get("taskStates")).isEmpty());
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
                    if (stored.state().terminal()) {
                        assertEquals(
                                phase.equals("cancel")
                                        ? RunState.CANCELLED
                                        : phase.equals("timeout")
                                                ? RunState.TIMED_OUT
                                                : RunState.SUCCEEDED,
                                stored.state());
                        var failure =
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                engine.resume(id)
                                                        .toCompletableFuture()
                                                        .get(7, TimeUnit.SECONDS));
                        assertEquals(
                                DurabilityException.Reason.TERMINAL_RUN,
                                assertInstanceOf(DurabilityException.class, failure.getCause())
                                        .reason());
                    } else {
                        var handle =
                                engine.resume(id).toCompletableFuture().get(10, TimeUnit.SECONDS);
                        var completion = handle.completion().toCompletableFuture();
                        boolean uncertainWrite =
                                phase.equals("unknown-write") && boundary.equals("before");
                        if (dynamic(phase)) {
                            var seen = new HashSet<UUID>();
                            boolean first = true;
                            long finish = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                            while (!completion.isDone() && System.nanoTime() < finish) {
                                for (var wait : handle.waitSnapshots().values())
                                    if (wait.phase() == WaitSnapshot.Phase.WAITING
                                            && seen.add(wait.waitId())) {
                                        assertEquals(
                                                EventReceipt.Status.ACCEPTED,
                                                handle.signal(
                                                                wait.event(
                                                                        first
                                                                                ? eventId
                                                                                : UUID.randomUUID(),
                                                                        Values.empty()))
                                                        .toCompletableFuture()
                                                        .get(7, TimeUnit.SECONDS)
                                                        .status());
                                        first = false;
                                    }
                                Thread.sleep(2);
                            }
                            assertTrue(completion.isDone());
                        } else if (!eventCommitted && !phase.equals("timeout") && !uncertainWrite) {
                            var wait = waiting(handle);
                            assertEquals(
                                    EventReceipt.Status.ACCEPTED,
                                    handle.signal(wait.event(eventId, Values.empty()))
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS)
                                            .status());
                        }
                        var result = handle.await();
                        if (phase.equals("task-state"))
                            assertEquals(
                                    new TaskStateSnapshot(1, Values.of("reservedTokens", 17L)),
                                    handle.taskStateSnapshots().get("agent.session.v1"));
                        if (phase.equals("timeout")) {
                            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
                            assertFalse(store.hasReceived(id, eventId));
                        } else if (uncertainWrite) {
                            assertEquals(MerakJobResult.Status.FAILED, result.status());
                            assertInstanceOf(
                                    UncertainAsyncOperationException.class, result.cause());
                            assertFalse(store.hasReceived(id, eventId));
                        } else {
                            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                            assertEquals(7, result.result().get("saved", Integer.class).get());
                            assertEquals(42, result.result().get("answer", Integer.class).get());
                            assertTrue(store.hasReceived(id, eventId));
                        }
                        assertEquals(
                                phase.equals("timeout")
                                        ? RunState.TIMED_OUT
                                        : uncertainWrite ? RunState.FAILED : RunState.SUCCEEDED,
                                store.load(id).orElseThrow().state());
                    }
                }
                assertEquals(
                        phase.equals("task-state")
                                        || phase.equals("completed") && boundary.equals("before")
                                ? 2
                                : 1,
                        calls("root"));
                int expectedWaits =
                        dynamic(phase)
                                ? phase.equals("fanout") ? 2 : phase.equals("loop") ? 3 : 6
                                : 1;
                if ((phase.equals("waiting") || dynamic(phase)) && boundary.equals("before"))
                    expectedWaits++;
                assertEquals(
                        phase.equals("unknown-write") && boundary.equals("before")
                                ? 0
                                : expectedWaits,
                        calls("wait"));
                assertEquals(
                        phase.equals("timeout")
                                        || phase.equals("cancel") && boundary.equals("after")
                                        || phase.equals("unknown-write")
                                                && boundary.equals("before")
                                ? 0
                                : phase.equals("terminal") && boundary.equals("before") ? 2 : 1,
                        calls("next"));
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    private int calls(String name) throws IOException {
        var path = directory.resolve(name + ".calls");
        return Files.exists(path) ? Files.readAllLines(path).size() : 0;
    }

    @RepeatedTest(5)
    void repeatedNestedRecoveryKeepsStorageRevisionSerialized() throws Exception {
        originalEngineRecoversAfterProcessKillAtEachTransactionBoundary("nested", "after");
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[1]);
        var selected = args[2];
        var fixture = fixture(directory, selected);
        var operation = new ThreadLocal<String>();
        var before = args[3].equals("before");
        var target =
                dynamic(selected)
                        ? "waiting"
                        : selected.equals("unknown-write") ? "completed" : selected;
        var base = source(args[0]);
        var id = new java.util.concurrent.atomic.AtomicReference<UUID>();
        var data =
                (DataSource)
                        Proxy.newProxyInstance(
                                DurableRuntimeCrashTest.class.getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, parameters) -> {
                                    var result = invoke(base, method, parameters);
                                    if (!(result instanceof Connection connection)) return result;
                                    return Proxy.newProxyInstance(
                                            DurableRuntimeCrashTest.class.getClassLoader(),
                                            new Class<?>[] {Connection.class},
                                            (ignored, call, values) -> {
                                                if (call.getName().equals("commit")
                                                        && target.equals(operation.get())) {
                                                    if (!before) invoke(connection, call, values);
                                                    Files.writeString(
                                                            directory.resolve("boundary.tmp"),
                                                            id.get().toString());
                                                    Files.move(
                                                            directory.resolve("boundary.tmp"),
                                                            directory.resolve("boundary"),
                                                            StandardCopyOption.ATOMIC_MOVE);
                                                    new CountDownLatch(1).await();
                                                }
                                                return invoke(connection, call, values);
                                            });
                                });
        try (var store = new GatedStore(new JdbcRunStore(data), operation, id);
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle =
                    selected.equals("claim")
                            ? engine.resume(UUID.fromString(args[5]))
                                    .toCompletableFuture()
                                    .get(20, TimeUnit.SECONDS)
                            : engine.submitDurable(
                                            selected.equals("timeout")
                                                    ? fixture.job()
                                                            .withTimeout(Duration.ofSeconds(3))
                                                    : fixture.job())
                                    .toCompletableFuture()
                                    .get(20, TimeUnit.SECONDS);
            var wait = waiting(handle);
            if (selected.equals("suspend"))
                engine.suspend(handle.id()).toCompletableFuture().get(20, TimeUnit.SECONDS);
            else if (selected.equals("cancel")) {
                handle.cancel();
                handle.await();
            } else if (selected.equals("event") || selected.equals("terminal")) {
                handle.signal(wait.event(UUID.fromString(args[4]), Values.empty()))
                        .toCompletableFuture()
                        .get(20, TimeUnit.SECONDS);
                handle.await();
            }
            new CountDownLatch(1).await();
        }
    }

    private static final class GatedStore implements RunStore {
        final JdbcRunStore store;
        final ThreadLocal<String> operation;
        final java.util.concurrent.atomic.AtomicReference<UUID> id;
        final Queue<String> commits = new ConcurrentLinkedQueue<>();

        GatedStore(
                JdbcRunStore store,
                ThreadLocal<String> operation,
                java.util.concurrent.atomic.AtomicReference<UUID> id) {
            this.store = store;
            this.operation = operation;
            this.id = id;
        }

        private <T> T around(String phase, UUID run, Supplier<T> action) {
            id.set(run);
            operation.set(phase);
            try {
                return action.get();
            } finally {
                operation.remove();
            }
        }

        @Override
        public void initialize() {
            store.initialize();
        }

        @Override
        public boolean create(StoredRun value) {
            return around("initial", value.runId(), () -> store.create(value));
        }

        @Override
        public WriteResult commit(StoreCommit value) {
            String phase =
                    value.next().revision() == 0
                            ? "initial"
                            : value.next().suspended()
                                    ? "suspend"
                                    : !value.receivedEventIds().isEmpty()
                                            ? "event"
                                            : value.next().state() == RunState.CANCELLED
                                                    ? "cancel"
                                                    : value.next().state() == RunState.TIMED_OUT
                                                            ? "timeout"
                                                            : value.next().state().terminal()
                                                                    ? "terminal"
                                                                    : value.next().state()
                                                                                    == RunState
                                                                                            .WAITING
                                                                            ? "waiting"
                                                                            : "other";
            if (phase.equals("other"))
                for (var event : value.outbox()) {
                    var metadata = event.metadata();
                    var node = (List<?>) metadata.get("node").orElse(List.of());
                    if (!node.isEmpty() && ((Map<?, ?>) node.get(0)).get("nodeId").equals("root")) {
                        String state = metadata.require("state", String.class);
                        if (state.equals("QUEUED")) phase = "dispatch";
                        else if (state.equals("SUCCEEDED")) phase = "completed";
                    }
                }
            if (value.outbox().stream()
                    .anyMatch(
                            event ->
                                    event.type().equals("TASK_EVENT")
                                            && ((List<?>)
                                                            event.metadata()
                                                                    .get("taskEvent")
                                                                    .orElse(List.of()))
                                                    .stream()
                                                            .anyMatch(
                                                                    raw ->
                                                                            ((Map<?, ?>) raw)
                                                                                    .get(
                                                                                            "namespace")
                                                                                    .equals(
                                                                                            "merak.state"))))
                phase = "task-state";
            commits.add(
                    "BEGIN run="
                            + value.next().runId()
                            + " expected="
                            + value.expectedRevision()
                            + " next="
                            + value.next().revision()
                            + " epoch="
                            + value.next().ownerEpoch()
                            + " state="
                            + value.next().state()
                            + " events="
                            + value.outbox().size()
                            + " received="
                            + value.receivedEventIds().size());
            var result = around(phase, value.next().runId(), () -> store.commit(value));
            commits.add("END next=" + value.next().revision() + " result=" + result);
            if (result != WriteResult.APPLIED) {
                System.err.println("STORE_DIAGNOSTIC " + commits);
                System.err.println(
                        "ACTUAL "
                                + store.load(value.next().runId())
                                        .map(
                                                run ->
                                                        "revision="
                                                                + run.revision()
                                                                + " epoch="
                                                                + run.ownerEpoch()
                                                                + " state="
                                                                + run.state())
                                        .orElse("missing"));
            }
            return result;
        }

        @Override
        public Optional<StoredRun> load(UUID run) {
            return store.load(run);
        }

        @Override
        public Optional<StoredRun> claim(UUID run, long revision, long epoch) {
            return around("claim", run, () -> store.claim(run, revision, epoch));
        }

        @Override
        public boolean hasReceived(UUID run, UUID event) {
            return store.hasReceived(run, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID run, long sequence, int limit) {
            return store.pendingEvents(run, sequence, limit);
        }

        @Override
        public boolean acknowledge(UUID run, long epoch, UUID event) {
            return store.acknowledge(run, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID run, long epoch, long sequence, int limit) {
            return store.pruneAcknowledged(run, epoch, sequence, limit);
        }

        @Override
        public void close() {
            store.close();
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
