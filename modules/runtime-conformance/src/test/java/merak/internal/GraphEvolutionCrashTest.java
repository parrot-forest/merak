package merak.internal;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.io.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 四模式按本次参数生成未知结构，原引擎在真实结构/派发/领取/完成窗口强杀。 */
@Timeout(45)
public class GraphEvolutionCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.platformBuilder()
                    .workerThreads(1)
                    .queueCapacity(32)
                    .build();
    private static final String OPERATION = "generated.crash.plan";

    private static String url(Path directory) {
        return "jdbc:h2:file:"
                + directory.resolve("run")
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(Path directory) {
        var data = new JdbcDataSource();
        data.setURL(url(directory));
        return data;
    }

    private static void record(Path directory, String kind, String data) {
        try {
            Files.writeString(
                    directory.resolve(kind + ".calls"),
                    data + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private List<String> calls(String kind) throws IOException {
        var path = directory.resolve(kind + ".calls");
        return Files.exists(path) ? Files.readAllLines(path) : List.of();
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static boolean event(StoreCommit commit, String phase) {
        return commit.outbox().stream()
                .flatMap(row -> CheckpointValues.list(row.metadata(), "taskEvent").stream())
                .map(CheckpointValues::object)
                .filter(
                        row ->
                                CheckpointValues.text(row, "namespace").equals("merak.graph")
                                        && CheckpointValues.text(row, "type").equals("EVOLUTION"))
                .anyMatch(
                        row ->
                                CheckpointValues.text(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(row, "metadata")),
                                                "phase")
                                        .equals(phase));
    }

    private static List<AttemptIdentity> active(StoredRun run) {
        return CheckpointValues.list(owner(run), "active").stream()
                .map(CheckpointValues::object)
                .map(
                        row ->
                                CheckpointValues.attempt(
                                        CheckpointValues.get(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(row, "activation")),
                                                "attempt")))
                .toList();
    }

    private static boolean firstResult(StoreCommit commit) {
        return commit.outbox().stream()
                .map(StoredEvent::metadata)
                .filter(
                        row ->
                                CheckpointValues.text(row, "kind").equals("NODE_STATE")
                                        && CheckpointValues.text(row, "state").equals("SUCCEEDED"))
                .flatMap(row -> CheckpointValues.list(row, "node").stream())
                .map(CheckpointValues::node)
                .anyMatch(node -> node.nodeId().equals("n0"));
    }

    private static void journalMatchesOutbox(RunStore store, StoredRun saved) {
        long sequence = 0;
        List<StoredEvent> events;
        do {
            events = store.pendingEvents(saved.runId(), sequence, 128);
            for (var event : events) {
                assertEquals(sequence + 1, event.sequence());
                sequence = event.sequence();
            }
        } while (events.size() == 128);
        assertTrue(sequence > 0);
        assertEquals(
                CheckpointValues.number(
                        CheckpointValues.object(CheckpointValues.get(owner(saved), "journal")),
                        "sequence"),
                sequence);
    }

    private static final class Window {
        final Path directory;
        final String phase, boundary;
        final AtomicReference<StoreCommit> selected = new AtomicReference<>(),
                latest = new AtomicReference<>();

        Window(Path directory, String phase, String boundary) {
            this.directory = directory;
            this.phase = phase;
            this.boundary = boundary;
        }

        void pause(StoreCommit commit) throws IOException {
            var process = ProcessHandle.current();
            Files.write(
                    directory.resolve("boundary.tmp"),
                    List.of(
                            commit.next().runId().toString(),
                            Long.toString(commit.next().revision()),
                            Long.toString(process.pid()),
                            process.info().startInstant().orElseThrow().toString()));
            Files.move(
                    directory.resolve("boundary.tmp"),
                    directory.resolve("boundary"),
                    StandardCopyOption.ATOMIC_MOVE);
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(failure);
            }
        }

        void worker(String point) throws IOException {
            if (phase.equals(point)) pause(Objects.requireNonNull(latest.get()));
        }

        RunStore wrap(JdbcRunStore store) {
            return (RunStore)
                    Proxy.newProxyInstance(
                            RunStore.class.getClassLoader(),
                            new Class<?>[] {RunStore.class},
                            (proxy, method, arguments) -> {
                                if (!method.getName().equals("commit"))
                                    try {
                                        return method.invoke(store, arguments);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                var commit = (StoreCommit) arguments[0];
                                boolean target =
                                        switch (phase) {
                                            case "proposed" -> event(commit, "PROPOSED");
                                            case "applied" -> event(commit, "APPLIED");
                                            case "dispatch" ->
                                                    active(commit.next()).stream()
                                                            .anyMatch(
                                                                    attempt ->
                                                                            attempt.node()
                                                                                    .nodeId()
                                                                                    .equals("n0"));
                                            case "result" -> firstResult(commit);
                                            case "merge" ->
                                                    event(commit, "COMPLETED")
                                                            && !event(commit, "APPLIED");
                                            default -> false;
                                        };
                                boolean stop = target && selected.compareAndSet(null, commit);
                                if (stop && boundary.equals("before")) pause(commit);
                                var result = store.commit(commit);
                                assertEquals(RunStore.WriteResult.APPLIED, result);
                                latest.set(commit);
                                if (stop && boundary.equals("after")) pause(commit);
                                return result;
                            });
        }
    }

    private record Fixture(GraphRegistry graphs, MerakJob job) {}

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static Fixture fixture(Path directory, GraphEvolutionMode mode, Window window) {
        var tasks = new TaskRegistry();
        var leaf = new TaskReference("generated.crash.leaf", "1");
        var planner = new TaskReference("generated.crash.source", "1");
        var done = new TaskReference("generated.crash.done", "1");
        ResumableTaskFactory leaves =
                configuration -> {
                    int ordinal = configuration.require("ordinal", Integer.class);
                    record(directory, "factory" + ordinal, "factory");
                    if (ordinal == 0 && window != null)
                        try {
                            window.worker("factory");
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    return context -> {
                        var attempt = context.attemptIdentity().orElseThrow();
                        record(
                                directory,
                                "leaf" + ordinal,
                                attempt.id() + ":" + attempt.ownerEpoch());
                        if (ordinal == 0 && window != null) window.worker("body");
                        context.setOutput("ordinal", ordinal);
                        context.setResult("answer", configuration.require("answer", Integer.class));
                    };
                };
        tasks.registerVersion(pure(leaf), leaves);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        ResumableTaskFactory planning =
                ignored ->
                        context -> {
                            record(
                                    directory,
                                    "planner",
                                    context.attemptIdentity().orElseThrow().id().toString());
                            int count = context.parameters().require("count", Integer.class),
                                    answer = context.parameters().require("answer", Integer.class);
                            var nodes = new ArrayList<Object>();
                            var patch = GraphPatch.builder();
                            for (int i = 0; i < count; i++) {
                                var data =
                                        Values.copyOf(
                                                Map.of(
                                                        "id",
                                                        "n" + i,
                                                        "dependsOn",
                                                        i == 0
                                                                ? mode
                                                                                == GraphEvolutionMode
                                                                                        .PATCH_SCOPE
                                                                        ? List.of("planner")
                                                                        : List.of()
                                                                : List.of("n" + (i - 1)),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        leaf.type(),
                                                                        "version",
                                                                        "1",
                                                                        "config",
                                                                        Map.of(
                                                                                "ordinal", i,
                                                                                "answer",
                                                                                answer)))));
                                nodes.add(data.asMap());
                                if (i == 0) patch.replaceNode(data);
                                else patch.addNode(data);
                            }
                            if (mode == GraphEvolutionMode.PATCH_SCOPE) {
                                patch.addEdge("n" + (count - 1), "done");
                                context.requestGraphEvolution(
                                        GraphEvolutionRequest.patch(OPERATION, 0, patch.build()));
                            } else
                                context.requestGraphEvolution(
                                        new GraphEvolutionRequest(
                                                OPERATION,
                                                mode,
                                                0,
                                                GraphDocument.of(
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "schemaVersion",
                                                                        1,
                                                                        "nodes",
                                                                        nodes))),
                                                Values.empty(),
                                                null,
                                                null,
                                                merak.api.GraphEvolutionRequest.FailurePolicy
                                                        .FAIL_NODE,
                                                null));
                        };
        tasks.registerVersion(pure(planner), planning)
                .registerVersion(
                        pure(done),
                        ignored ->
                                context -> {
                                    record(
                                            directory,
                                            "done",
                                            context.attemptIdentity().orElseThrow().ownerEpoch()
                                                    + "");
                                    if (mode != GraphEvolutionMode.PATCH_SCOPE)
                                        assertEquals(
                                                42,
                                                GraphEvolutionResult.from(context.input("planner"))
                                                        .result()
                                                        .require("answer", Integer.class));
                                    context.setResult("answer", 42);
                                    context.requestEventWait(
                                            new WaitRequest(
                                                    "crash.finish",
                                                    Values.empty(),
                                                    ConfigurationSchema.anyObject(),
                                                    Duration.ofSeconds(60),
                                                    1024));
                                });
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var old = new TaskReference("generated.crash.old", "1");
            tasks.registerVersion(
                    pure(old),
                    ignored ->
                            context -> {
                                record(directory, "old", "old");
                                throw new AssertionError("Retired task ran");
                            });
            builder.node("n0", List.of("planner"), tasks.bind(old, Values.empty()));
        }
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "done",
                    List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "n0" : "planner"),
                    tasks.bind(done, Values.empty()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("generated.crash", "1", "handlers.1", builder.build(), null).graph();
        return new Fixture(
                graphs,
                new MerakJob(
                        "generated.crash",
                        graph,
                        Values.copyOf(Map.of("count", 3, "answer", 42)),
                        Duration.ofSeconds(90)));
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode -> {
                            var phases =
                                    new ArrayList<>(
                                            List.of("proposed", "applied", "dispatch", "result"));
                            if (mode != GraphEvolutionMode.PATCH_SCOPE) phases.add("merge");
                            return Stream.concat(
                                    phases.stream()
                                            .flatMap(
                                                    phase ->
                                                            Stream.of("before", "after")
                                                                    .map(
                                                                            boundary ->
                                                                                    Arguments.of(
                                                                                            mode,
                                                                                            phase,
                                                                                            boundary))),
                                    Stream.of("claim", "factory", "body")
                                            .map(phase -> Arguments.of(mode, phase, "entered")));
                        });
    }

    @ParameterizedTest
    @MethodSource("cases")
    void generatedStructureAndDispatchSurviveActualProcessDeath(
            GraphEvolutionMode mode, String phase, String boundary) throws Exception {
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                mode.name(),
                                phase,
                                boundary)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var marker = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(marker) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return mode
                                    + "/"
                                    + phase
                                    + "/"
                                    + boundary
                                    + ": "
                                    + Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var mark = Files.readAllLines(marker);
            var id = UUID.fromString(mark.get(0));
            long revision = Long.parseLong(mark.get(1));
            assertEquals(child.pid(), Long.parseLong(mark.get(2)));
            assertEquals(child.info().startInstant().orElseThrow().toString(), mark.get(3));
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            assertFalse(child.isAlive());
            if (Set.of("proposed", "applied", "dispatch", "claim").contains(phase))
                assertEquals(List.of(), calls("factory0"));
            if (phase.equals("factory")) {
                assertEquals(1, calls("factory0").size());
                assertEquals(List.of(), calls("leaf0"));
            }
            if (phase.equals("body")) assertEquals(1, calls("leaf0").size());
            assertEquals(List.of(), calls("old"));
            var fixture = fixture(directory, mode, null);
            try (var store = new JdbcRunStore(source(directory))) {
                store.initialize();
                var saved = store.load(id).orElseThrow();
                journalMatchesOutbox(store, saved);
                if (boundary.equals("before") || boundary.equals("after"))
                    assertEquals(revision - (boundary.equals("before") ? 1 : 0), saved.revision());
                else assertTrue(saved.revision() >= revision);
                var resources =
                        CheckpointValues.object(CheckpointValues.get(owner(saved), "resources"));
                var initial =
                        resources
                                .get("evolution")
                                .map(
                                        value ->
                                                EvolutionBudget.restore(
                                                        CheckpointValues.object(value)))
                                .orElseGet(EvolutionBudget::new)
                                .snapshot(id, 0, 0, 0, false);
                assertEquals(
                        phase.equals("proposed") && boundary.equals("before") ? 0 : 1,
                        initial.proposedOperations());
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
                    if (saved.state().terminal()) {
                        assertEquals(RunState.SUCCEEDED, saved.state());
                        assertEquals(mode, GraphEvolutionMode.CONTINUE_WITH_GRAPH);
                        var failure =
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                engine.resume(id)
                                                        .toCompletableFuture()
                                                        .get(8, TimeUnit.SECONDS));
                        assertEquals(
                                DurabilityException.Reason.TERMINAL_RUN,
                                assertInstanceOf(DurabilityException.class, failure.getCause())
                                        .reason());
                    } else {
                        var handle =
                                engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                        var completion = handle.completion().toCompletableFuture();
                        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH) {
                            assertTimeoutPreemptively(
                                    Duration.ofSeconds(8),
                                    () -> {
                                        while (handle.waitSnapshots().values().stream()
                                                        .noneMatch(
                                                                wait ->
                                                                        wait.phase()
                                                                                == WaitSnapshot
                                                                                        .Phase
                                                                                        .WAITING)
                                                && !completion.isDone()) Thread.sleep(1);
                                    });
                            var wait =
                                    handle.waitSnapshots().values().stream()
                                            .filter(
                                                    value ->
                                                            value.phase()
                                                                    == WaitSnapshot.Phase.WAITING)
                                            .findFirst()
                                            .orElseThrow();
                            assertEquals(
                                    EventReceipt.Status.ACCEPTED,
                                    handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                            .toCompletableFuture()
                                            .get(8, TimeUnit.SECONDS)
                                            .status());
                        }
                        var result = completion.get(8, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        var usage = handle.graphEvolutionUsage().orElseThrow();
                        assertEquals(1, usage.proposedOperations());
                        assertEquals(1, usage.appliedOperations());
                        assertEquals(
                                mode == GraphEvolutionMode.PATCH_SCOPE ? 4 : 3,
                                usage.generatedNodes());
                        var operations = handle.graphEvolutions(8, 65536).operations();
                        assertEquals(1, operations.size());
                        assertEquals(
                                GraphEvolutionSnapshot.Phase.COMPLETED, operations.get(0).phase());
                        assertEquals(
                                mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                                handle.topologySnapshots().get("/").revision());
                    }
                }
                var terminal = store.load(id).orElseThrow();
                assertEquals(RunState.SUCCEEDED, terminal.state());
                assertEquals(saved.deadline(), terminal.deadline());
                journalMatchesOutbox(store, terminal);
                var terminalData =
                        CheckpointValues.object(
                                CheckpointValues.list(terminal.checkpoint(), "terminal").get(0));
                assertEquals(
                        42,
                        ExpansionValues.fromDocument(CheckpointValues.get(terminalData, "result"))
                                .require("answer", Integer.class));
                var terminalResources =
                        CheckpointValues.object(CheckpointValues.get(owner(terminal), "resources"));
                var finalUsage =
                        EvolutionBudget.restore(
                                        CheckpointValues.object(
                                                CheckpointValues.get(
                                                        terminalResources, "evolution")))
                                .snapshot(id, 0, 0, 0, true);
                assertEquals(1, finalUsage.proposedOperations());
                assertEquals(1, finalUsage.appliedOperations());
                assertEquals(1, finalUsage.validationAttempts());
                assertEquals(
                        mode == GraphEvolutionMode.PATCH_SCOPE ? 4 : 3,
                        finalUsage.generatedNodes());
                if (initial.proposedOperations() != 0)
                    assertEquals(initial.documentBytes(), finalUsage.documentBytes());
                assertEquals(
                        phase.equals("proposed") && boundary.equals("before") ? 2 : 1,
                        calls("planner").size());
                assertEquals(List.of(), calls("old"));
                for (int i = 0; i < 3; i++) {
                    boolean replay =
                            i == 0
                                            && (phase.equals("body")
                                                    || phase.equals("result")
                                                            && boundary.equals("before"))
                                    || i == 2 && phase.equals("merge") && boundary.equals("before");
                    assertEquals(
                            replay ? 2 : 1,
                            calls("leaf" + i).size(),
                            "Unexpected replay count for leaf " + i);
                }
                System.out.println(
                        "GRAPH_EVOLUTION_CRASH mode="
                                + mode
                                + " phase="
                                + phase
                                + "/"
                                + boundary
                                + " run="
                                + id
                                + " pid="
                                + mark.get(2)
                                + " started="
                                + mark.get(3)
                                + " candidateRevision="
                                + revision
                                + " savedRevision="
                                + saved.revision()
                                + " planners="
                                + calls("planner").size()
                                + " leafCalls="
                                + List.of(
                                        calls("leaf0").size(),
                                        calls("leaf1").size(),
                                        calls("leaf2").size()));
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var mode = GraphEvolutionMode.valueOf(args[1]);
        var window = new Window(directory, args[2], args[3]);
        var fixture = fixture(directory, mode, window);
        var submissions = new AtomicInteger();
        var target = new AtomicReference<Runnable>();
        var workers =
                new ThreadPoolExecutor(
                        1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32)) {
                    @Override
                    public void execute(Runnable task) {
                        if (submissions.incrementAndGet() == 2) target.set(task);
                        super.execute(task);
                    }

                    @Override
                    protected void beforeExecute(Thread thread, Runnable task) {
                        if (task == target.get())
                            try {
                                window.worker("claim");
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                    }
                };
        try (var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder().workerExecutor(workers).build().toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        window.wrap(store), fixture.graphs()))
                                        .build())) {
            engine.submitDurable(fixture.job()).toCompletableFuture().get(15, TimeUnit.SECONDS);
            new CountDownLatch(1).await();
        } finally {
            workers.shutdownNow();
        }
    }
}
