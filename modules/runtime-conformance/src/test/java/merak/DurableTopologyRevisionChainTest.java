package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(90)
class DurableTopologyRevisionChainTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();
    private static final TaskReference PLANNER = new TaskReference("topology.chain.planner", "1"),
            GATE = new TaskReference("topology.chain.wait", "1"),
            LEAF = new TaskReference("topology.chain.leaf", "1");

    private record Fixture(
            GraphRegistry graphs,
            MerakJob job,
            AtomicInteger planners,
            AtomicInteger gates,
            AtomicInteger leafFactories,
            AtomicInteger leaves) {}

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static Values leaf(int generation) {
        return Values.copyOf(
                Map.of(
                        "id",
                        "future",
                        "dependsOn",
                        List.of("g4"),
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        LEAF.type(),
                                        "version",
                                        LEAF.version(),
                                        "config",
                                        Map.of("generation", generation)))));
    }

    private static Fixture fixture(boolean composedOperations) {
        var planners = new AtomicInteger();
        var gates = new AtomicInteger();
        var factories = new AtomicInteger();
        var leaves = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(LEAF),
                                (ResumableTaskFactory)
                                        config -> {
                                            factories.incrementAndGet();
                                            return context -> {
                                                leaves.incrementAndGet();
                                                assertEquals(
                                                        3,
                                                        config.require(
                                                                "generation", Integer.class));
                                                context.setResult("answer", 42);
                                            };
                                        })
                        .registerVersion(
                                pure(GATE),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    gates.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "topology.chain."
                                                                            + config.require(
                                                                                    "turn",
                                                                                    Integer.class),
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(60),
                                                                    1024));
                                                })
                        .registerVersion(
                                pure(PLANNER),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    int turn =
                                                            config.require("turn", Integer.class);
                                                    var patch =
                                                            composedOperations
                                                                    ? switch (turn) {
                                                                        case 1 -> {
                                                                            var review =
                                                                                    new LinkedHashMap<>(
                                                                                            leaf(-1).asMap());
                                                                            review.put(
                                                                                    "id", "review");
                                                                            yield GraphPatch
                                                                                    .builder()
                                                                                    .addNode(
                                                                                            Values
                                                                                                    .copyOf(
                                                                                                            review))
                                                                                    .addEdge(
                                                                                            "review",
                                                                                            "future")
                                                                                    .build();
                                                                        }
                                                                        case 2 ->
                                                                                GraphPatch.builder()
                                                                                        .removeEdge(
                                                                                                "review",
                                                                                                "future")
                                                                                        .updateBindings(
                                                                                                "future",
                                                                                                Values
                                                                                                        .copyOf(
                                                                                                                Map
                                                                                                                        .of(
                                                                                                                                "inputBindings",
                                                                                                                                Map
                                                                                                                                        .of(
                                                                                                                                                "seed",
                                                                                                                                                Map
                                                                                                                                                        .of(
                                                                                                                                                                "from",
                                                                                                                                                                "parameter",
                                                                                                                                                                "key",
                                                                                                                                                                "seed")))))
                                                                                        .build();
                                                                        case 3 ->
                                                                                GraphPatch.builder()
                                                                                        .replaceRegion(
                                                                                                Set
                                                                                                        .of(
                                                                                                                "future"),
                                                                                                List
                                                                                                        .of(
                                                                                                                leaf(
                                                                                                                        3)),
                                                                                                Map
                                                                                                        .of())
                                                                                        .removeNode(
                                                                                                "review")
                                                                                        .build();
                                                                        case 4 ->
                                                                                GraphPatch.builder()
                                                                                        .replaceNode(
                                                                                                leaf(
                                                                                                        3))
                                                                                        .build();
                                                                        default ->
                                                                                throw new AssertionError(
                                                                                        turn);
                                                                    }
                                                                    : switch (turn) {
                                                                        case 1 ->
                                                                                GraphPatch.builder()
                                                                                        .replaceNode(
                                                                                                leaf(
                                                                                                        1))
                                                                                        .build();
                                                                        case 2 ->
                                                                                GraphPatch.builder()
                                                                                        .removeNode(
                                                                                                "future")
                                                                                        .build();
                                                                        case 3 ->
                                                                                GraphPatch.builder()
                                                                                        .addNode(
                                                                                                leaf(
                                                                                                        2))
                                                                                        .build();
                                                                        case 4 ->
                                                                                GraphPatch.builder()
                                                                                        .replaceNode(
                                                                                                leaf(
                                                                                                        3))
                                                                                        .build();
                                                                        default ->
                                                                                throw new AssertionError(
                                                                                        turn);
                                                                    };
                                                    context.requestGraphEvolution(
                                                            GraphEvolutionRequest.patch(
                                                                    "turn" + turn,
                                                                    turn - 1,
                                                                    patch));
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var builder = ActorAgentGraph.builder();
        for (int turn = 1; turn <= 4; turn++) {
            builder.evolvingNode(
                    "p" + turn,
                    turn == 1 ? List.of() : List.of("g" + (turn - 1)),
                    policy,
                    tasks.bind(PLANNER, Values.of("turn", turn)));
            builder.node(
                    "g" + turn, List.of("p" + turn), tasks.bind(GATE, Values.of("turn", turn)));
        }
        builder.node("future", List.of("g4"), tasks.bind(LEAF, Values.of("generation", 0)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("topology.chain", "1", "handlers.1", builder.build(), null).graph();
        return new Fixture(
                graphs,
                new MerakJob(
                        "topology.chain", graph, Values.of("seed", 42), Duration.ofSeconds(80)),
                planners,
                gates,
                factories,
                leaves);
    }

    private static final class CommitGate {
        final int turn;
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);

        CommitGate(int turn) {
            this.turn = turn;
        }

        void open() {
            release.countDown();
        }
    }

    private static boolean applied(StoreCommit value, int turn) {
        return value.outbox().stream()
                .flatMap(
                        event ->
                                ((List<?>) event.metadata().get("taskEvent").orElse(List.of()))
                                        .stream())
                .map(raw -> (Map<?, ?>) raw)
                .filter(
                        row ->
                                "merak.graph".equals(row.get("namespace"))
                                        && "EVOLUTION".equals(row.get("type")))
                .map(row -> (Map<?, ?>) row.get("metadata"))
                .anyMatch(
                        row ->
                                "APPLIED".equals(row.get("phase"))
                                        && ("turn" + turn).equals(row.get("operationId")));
    }

    private static final class Store implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<CommitGate> gate = new AtomicReference<>();
        final String failure;
        final AtomicBoolean injected = new AtomicBoolean();

        Store(String failure) {
            this.failure = failure;
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(data);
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
        public Optional<StoredRun> load(UUID run) {
            return delegate.load(run);
        }

        @Override
        public Optional<StoredRun> claim(UUID run, long revision, long epoch) {
            return delegate.claim(run, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit value) {
            var current = gate.get();
            if (current != null
                    && applied(value, current.turn)
                    && gate.compareAndSet(current, null)) {
                current.entered.countDown();
                try {
                    if (!current.release.await(15, TimeUnit.SECONDS))
                        throw new IllegalStateException("Topology commit gate expired");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
            if (!failure.equals("normal")
                    && applied(value, 3)
                    && injected.compareAndSet(false, true)) {
                if (failure.equals("after")) delegate.commit(value);
                throw new IllegalStateException("private_topology_store_failure");
            }
            return delegate.commit(value);
        }

        @Override
        public boolean hasReceived(UUID run, UUID event) {
            return delegate.hasReceived(run, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID run, long sequence, int limit) {
            return delegate.pendingEvents(run, sequence, limit);
        }

        @Override
        public boolean acknowledge(UUID run, long epoch, UUID event) {
            return delegate.acknowledge(run, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID run, long epoch, long sequence, int limit) {
            return delegate.pruneAcknowledged(run, epoch, sequence, limit);
        }

        @Override
        public void close() {
            var current = gate.getAndSet(null);
            if (current != null) current.open();
            delegate.close();
        }
    }

    private static MerakEngine engine(Store store, Fixture fixture) {
        return MerakEngine.createAndStart(
                CONFIG.toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, fixture.graphs()))
                        .build());
    }

    private static WaitSnapshot waiting(JobHandle handle, int turn) {
        var completion = handle.completion().toCompletableFuture();
        assertTimeoutPreemptively(
                Duration.ofSeconds(10),
                () -> {
                    while (!completion.isDone()
                            && handle.waitSnapshots().values().stream()
                                    .noneMatch(
                                            wait ->
                                                    wait.phase() == WaitSnapshot.Phase.WAITING
                                                            && wait.attempt()
                                                                    .node()
                                                                    .nodeId()
                                                                    .equals("g" + turn)))
                        Thread.sleep(1);
                });
        assertFalse(completion.isDone());
        return handle.waitSnapshots().values().stream()
                .filter(
                        wait ->
                                wait.phase() == WaitSnapshot.Phase.WAITING
                                        && wait.attempt().node().nodeId().equals("g" + turn))
                .findFirst()
                .orElseThrow();
    }

    private static void sameInstances(
            ScopeTopologySnapshot expected, ScopeTopologySnapshot actual) {
        assertEquals(expected.revision(), actual.revision());
        assertEquals(expected.retired(), actual.retired());
        assertEquals(expected.active().keySet(), actual.active().keySet());
        expected.active()
                .forEach(
                        (id, node) -> {
                            var next = actual.active().get(id);
                            assertEquals(node.instanceId(), next.instanceId());
                            assertEquals(node.declarationIndex(), next.declarationIndex());
                            assertEquals(node.node().identity(), next.node().identity());
                        });
    }

    private static void usage(JobHandle handle, int revision, boolean composedOperations) {
        var usage = handle.graphEvolutionUsage().orElseThrow();
        long instances =
                composedOperations
                        ? new long[] {0, 2, 3, 4, 5}[revision]
                        : revision == 0 ? 0 : revision <= 2 ? 1 : revision - 1;
        assertEquals(revision, usage.appliedOperations());
        assertEquals(
                composedOperations ? new long[] {0, 2, 3, 5, 6}[revision] : revision,
                usage.generatedNodes());
        assertEquals(9 + instances, usage.admittedNodes());
        if (composedOperations)
            assertEquals(new long[] {0, 3, 4, 5, 6}[revision], usage.generatedEdges());
    }

    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        composed ->
                                Stream.of("normal", "before", "after")
                                        .map(failure -> Arguments.of(failure, composed)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void committedTopologyKeepsFourRevisionsAndRetiredGenerationsAcrossTakeoversAndUncertainCommits(
            String failure, boolean composedOperations) throws Exception {
        var fixture = fixture(composedOperations);
        try (var store = new Store(failure)) {
            MerakEngine engine = engine(store, fixture);
            JobHandle handle = null;
            ScopeTopologySnapshot previous = null;
            WaitSnapshot oldWait = null;
            UUID run = null;
            var originals = new ArrayList<ScopeTopologySnapshot>();
            try {
                for (int turn = 1; turn <= 4; turn++) {
                    var gate = new CommitGate(turn);
                    store.gate.set(gate);
                    if (turn == 1) {
                        handle =
                                engine.submitDurable(fixture.job())
                                        .toCompletableFuture()
                                        .get(10, TimeUnit.SECONDS);
                        run = handle.id();
                    } else {
                        handle = engine.resume(run).toCompletableFuture().get(10, TimeUnit.SECONDS);
                        var recoveredWait = waiting(handle, turn - 1);
                        sameInstances(previous, handle.topologySnapshots().get("/"));
                        usage(handle, turn - 1, composedOperations);
                        assertEquals(oldWait.waitId(), recoveredWait.waitId());
                        assertEquals(
                                EventReceipt.Status.WRONG_IDENTITY,
                                handle.signal(oldWait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(10, TimeUnit.SECONDS)
                                        .status());
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(
                                                recoveredWait.event(
                                                        UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(10, TimeUnit.SECONDS)
                                        .status());
                    }
                    try {
                        assertTrue(gate.entered.await(10, TimeUnit.SECONDS));
                        var blocked = handle.topologySnapshots().get("/");
                        assertEquals(turn - 1, blocked.revision());
                        usage(handle, turn - 1, composedOperations);
                        if (previous != null) sameInstances(previous, blocked);
                        else {
                            originals.add(blocked);
                            assertEquals(
                                    0,
                                    blocked.active().get("future").node().identity().generation());
                        }
                        assertEquals(0, fixture.leafFactories().get());
                        assertEquals(0, fixture.leaves().get());
                    } finally {
                        gate.open();
                    }
                    if (turn == 3 && !failure.equals("normal")) {
                        var failedHandle = handle;
                        var error =
                                assertInstanceOf(
                                        DurabilityException.class,
                                        assertThrows(
                                                        ExecutionException.class,
                                                        () ->
                                                                failedHandle
                                                                        .completion()
                                                                        .toCompletableFuture()
                                                                        .get(10, TimeUnit.SECONDS))
                                                .getCause());
                        assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, error.reason());
                        assertFalse(error.toString().contains("private_"));
                        sameInstances(previous, handle.topologySnapshots().get("/"));
                        usage(handle, 2, composedOperations);
                        assertFalse(store.load(run).orElseThrow().state().terminal());
                        engine.close();
                        engine = engine(store, fixture);
                        handle = engine.resume(run).toCompletableFuture().get(10, TimeUnit.SECONDS);
                    }
                    var wait = waiting(handle, turn);
                    var current = handle.topologySnapshots().get("/");
                    assertEquals(turn, current.revision());
                    usage(handle, turn, composedOperations);
                    assertEquals(turn, fixture.planners().get());
                    assertEquals(turn, fixture.gates().get());
                    assertEquals(0, fixture.leafFactories().get());
                    assertEquals(
                            composedOperations
                                    ? new int[] {0, 1, 2, 4, 5}[turn]
                                    : turn < 3 ? turn : turn - 1,
                            current.retired().size());
                    if (turn == 2 && !composedOperations)
                        assertFalse(current.active().containsKey("future"));
                    else {
                        var future = current.active().get("future");
                        assertEquals(
                                composedOperations ? turn : turn == 1 ? 1 : turn - 1,
                                future.node().identity().generation());
                        assertEquals(
                                composedOperations
                                        ? new int[] {0, 9, 11, 12, 13}[turn]
                                        : turn == 1 ? 9 : turn == 3 ? 10 : 11,
                                future.declarationIndex());
                        assertEquals(NodeState.PENDING, future.node().state());
                    }
                    if (previous != null)
                        previous.active()
                                .forEach(
                                        (id, node) -> {
                                            if (!id.equals("future") && !id.equals("review"))
                                                assertEquals(
                                                        node.instanceId(),
                                                        current.active().get(id).instanceId());
                                        });
                    if (composedOperations) {
                        assertEquals(turn < 3, current.active().containsKey("review"));
                        assertEquals(
                                turn == 1 ? Set.of("g4", "review") : Set.of("g4"),
                                Set.copyOf(current.plan().nodes().get("future").dependencies()));
                        if (turn == 2)
                            assertEquals(
                                    Set.of("seed"),
                                    current.plan()
                                            .nodes()
                                            .get("future")
                                            .bindings()
                                            .inputs()
                                            .keySet());
                    }
                    previous = current;
                    originals.add(current);
                    oldWait = wait;
                    if (turn < 4) {
                        engine.suspend(run).toCompletableFuture().get(10, TimeUnit.SECONDS);
                        engine.close();
                        engine = engine(store, fixture);
                    } else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(10, TimeUnit.SECONDS)
                                        .status());
                        var result =
                                handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(1, fixture.leafFactories().get());
                        assertEquals(1, fixture.leaves().get());
                        assertEquals(RunState.SUCCEEDED, store.load(run).orElseThrow().state());
                        usage(handle, 4, composedOperations);
                        var topology = handle.topologySnapshots().get("/");
                        assertEquals(composedOperations ? 5 : 3, topology.retired().size());
                        assertEquals(
                                composedOperations ? Set.of(0L, 1L, 2L, 3L) : Set.of(0L, 1L, 2L),
                                topology.retired().values().stream()
                                        .map(node -> node.node().identity().generation())
                                        .collect(java.util.stream.Collectors.toSet()));
                        assertEquals(
                                composedOperations ? 6 : 4,
                                java.util.stream.Stream.concat(
                                                topology.retired().values().stream(),
                                                java.util.stream.Stream.of(
                                                        topology.active().get("future")))
                                        .map(ScopeTopologySnapshot.Instance::instanceId)
                                        .distinct()
                                        .count());
                        assertEquals(
                                composedOperations ? 4 : 3,
                                handle.graphEvolutionUsage().orElseThrow().maxNodeGeneration());
                    }
                }
                assertEquals(
                        List.of(0L, 1L, 2L, 3L, 4L),
                        originals.stream().map(ScopeTopologySnapshot::revision).toList());
                assertEquals(
                        0, originals.get(0).active().get("future").node().identity().generation());
                assertEquals(
                        1, originals.get(1).active().get("future").node().identity().generation());
                if (composedOperations)
                    assertEquals(
                            2,
                            originals.get(2).active().get("future").node().identity().generation());
                else assertFalse(originals.get(2).active().containsKey("future"));
                assertEquals(!failure.equals("normal"), store.injected.get());
            } finally {
                engine.close();
            }
        }
    }
}
