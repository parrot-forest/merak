package merak;

import merak.api.*;
import merak.agent.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class DurableGraphEvolutionTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();
    private static final Duration WAIT = Duration.ofSeconds(25);

    private record Fixture(
            GraphRegistry graphs,
            MerakJob job,
            AtomicInteger planners,
            AtomicInteger factories,
            AtomicInteger calls,
            AtomicInteger oldCalls) {}

    private static TaskDescriptor descriptor(TaskReference ref) {
        return new TaskDescriptor(
                ref,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static Fixture fixture(GraphEvolutionMode mode, int size) {
        return fixture(
                mode, size, TaskDescriptor.Recovery.REPLAY_SAFE, (configuration, checkpoint) -> {});
    }

    private static Fixture fixture(
            GraphEvolutionMode mode,
            int size,
            TaskDescriptor.Recovery recovery,
            BiConsumer<Values, TaskCheckpointView> validation) {
        var planners = new AtomicInteger();
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var leaf = new TaskReference("durable.generated.leaf", "1");
        var planner = new TaskReference("durable.generated.planner", "1");
        class LeafFactory implements CheckpointTaskFactory, ResumableTaskFactory {
            @Override
            public void validateCheckpoint(Values configuration, TaskCheckpointView checkpoint) {
                validation.accept(configuration, checkpoint);
            }

            @Override
            public Task apply(Values configuration) {
                factories.incrementAndGet();
                return context -> {
                    calls.incrementAndGet();
                    context.setOutput("ordinal", configuration.require("ordinal", Integer.class));
                    if (configuration.require("last", Boolean.class)) {
                        context.setResult("answer", 42);
                        context.requestEventWait(
                                new WaitRequest(
                                        "generated.finish",
                                        Values.empty(),
                                        ConfigurationSchema.anyObject(),
                                        WAIT,
                                        1024));
                    }
                };
            }
        }
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        recovery,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new LeafFactory());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        var nodes = new ArrayList<Values>();
        var patch = GraphPatch.builder();
        for (int n = 0; n < size; n++) {
            String id = mode == GraphEvolutionMode.PATCH_SCOPE && n == 0 ? "future" : "new" + n;
            List<String> depends =
                    n == 0
                            ? mode == GraphEvolutionMode.PATCH_SCOPE
                                    ? List.of("planner")
                                    : List.of()
                            : List.of(
                                    mode == GraphEvolutionMode.PATCH_SCOPE && n == 1
                                            ? "future"
                                            : "new" + (n - 1));
            var node =
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    id,
                                    "dependsOn",
                                    depends,
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    leaf.type(),
                                                    "version",
                                                    leaf.version(),
                                                    "config",
                                                    Map.of("ordinal", n, "last", n == size - 1)))));
            nodes.add(node);
            if (n == 0) patch.replaceNode(node);
            else patch.addNode(node);
        }
        if (size > 1) patch.addEdge("new" + (size - 1), "done");
        var request =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch("public.plan", 0, patch.build())
                        : new GraphEvolutionRequest(
                                "public.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        nodes.stream()
                                                                .map(Values::asMap)
                                                                .toList()))),
                                Values.of("size", size),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        tasks.registerVersion(
                descriptor(planner),
                ignored ->
                        context -> {
                            planners.incrementAndGet();
                            context.requestGraphEvolution(request);
                        });
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var old = new TaskReference("durable.generated.old", "1");
            tasks.registerVersion(
                    descriptor(old), ignored -> context -> oldCalls.incrementAndGet());
            builder.node("future", List.of("planner"), tasks.bind(old, Values.empty()));
        }
        var done = new TaskReference("durable.generated.done", "1");
        tasks.registerVersion(
                descriptor(done),
                ignored ->
                        context -> {
                            if (mode != GraphEvolutionMode.PATCH_SCOPE)
                                context.setResult(
                                        "answer",
                                        GraphEvolutionResult.from(context.input("planner"))
                                                .result()
                                                .require("answer", Integer.class));
                        });
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "done",
                    List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "planner"),
                    tasks.bind(done, Values.empty()));
        var graphs = new GraphRegistry();
        var published = graphs.publish("generated", "1", "handlers.1", builder.build(), null);
        return new Fixture(
                graphs,
                MerakJob.of("public.generated", published.graph())
                        .withTimeout(Duration.ofSeconds(35)),
                planners,
                factories,
                calls,
                oldCalls);
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(mode -> Stream.of(1, 3, 9).map(size -> Arguments.of(mode, size)));
    }

    private static Stream<Arguments> failureCases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(mode -> Stream.of(false, true).map(after -> Arguments.of(mode, after)));
    }

    private static Stream<Arguments> interruptions() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of("cancel", "suspend", "deadline")
                                        .map(kind -> Arguments.of(mode, kind)));
    }

    private static void eventually(BooleanSupplier test) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!test.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        eventually(
                () ->
                        completion.isDone()
                                || handle.waitSnapshots().values().stream()
                                        .anyMatch(
                                                wait ->
                                                        wait.phase()
                                                                == WaitSnapshot.Phase.WAITING));
        assertFalse(completion.isDone(), "Run ended before its generated wait");
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static GraphEvolutionSnapshot atEpoch(GraphEvolutionSnapshot snapshot, long epoch) {
        var source = snapshot.sourceAttempt();
        var owned =
                new AttemptIdentity(
                        source.node(),
                        source.number(),
                        source.id(),
                        epoch,
                        source.createdRevision());
        return new GraphEvolutionSnapshot(
                snapshot.sequence(),
                snapshot.scope(),
                snapshot.operationId(),
                snapshot.mode(),
                owned,
                snapshot.proposalHash(),
                snapshot.contentHash(),
                snapshot.policyHash(),
                snapshot.phase(),
                snapshot.accepted(),
                snapshot.topologyRevision(),
                snapshot.reason(),
                snapshot.resultAvailable());
    }

    private static boolean applied(StoreCommit commit) {
        return commit.outbox().stream()
                .flatMap(
                        event ->
                                ((List<?>) event.metadata().get("taskEvent").orElse(List.of()))
                                        .stream())
                .map(raw -> (Map<?, ?>) raw)
                .filter(
                        row ->
                                "merak.graph".equals(row.get("namespace"))
                                        && "EVOLUTION".equals(row.get("type")))
                .anyMatch(row -> "APPLIED".equals(((Map<?, ?>) row.get("metadata")).get("phase")));
    }

    private static final class Gate {
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();
        final Predicate<StoreCommit> matches;

        Gate() {
            this(DurableGraphEvolutionTest::applied);
        }

        Gate(Predicate<StoreCommit> matches) {
            this.matches = matches;
        }

        void open() {
            release.countDown();
        }
    }

    private static final class Store implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<Gate> appliedGate = new AtomicReference<>();
        final AtomicReference<Boolean> failApplied = new AtomicReference<>();
        final AtomicReference<StoreCommit> failedApplied = new AtomicReference<>();
        final AtomicReference<UnaryOperator<StoredRun>> loaded =
                new AtomicReference<>(UnaryOperator.identity());
        final AtomicInteger claims = new AtomicInteger();

        Store() {
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(data);
        }

        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun value) {
            return delegate.create(value);
        }

        @Override
        public Optional<StoredRun> load(UUID id) {
            return delegate.load(id).map(loaded.get());
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            claims.incrementAndGet();
            return delegate.claim(id, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit value) {
            var gate = appliedGate.get();
            if (gate != null && gate.matches.test(value) && appliedGate.compareAndSet(gate, null)) {
                gate.candidate.set(value);
                gate.entered.countDown();
                try {
                    if (!gate.release.await(10, TimeUnit.SECONDS))
                        throw new IllegalStateException("Generated graph commit gate expired");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
            if (applied(value)) {
                var failure = failApplied.getAndSet(null);
                if (failure != null) {
                    failedApplied.set(value);
                    if (failure) delegate.commit(value);
                    throw new IllegalStateException("private_generated_store_failure");
                }
            }
            return delegate.commit(value);
        }

        @Override
        public boolean hasReceived(UUID id, UUID event) {
            return delegate.hasReceived(id, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID id, long sequence, int limit) {
            return delegate.pendingEvents(id, sequence, limit);
        }

        @Override
        public boolean acknowledge(UUID id, long epoch, UUID event) {
            return delegate.acknowledge(id, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID id, long epoch, long sequence, int limit) {
            return delegate.pruneAcknowledged(id, epoch, sequence, limit);
        }

        @Override
        public void close() {
            var gate = appliedGate.getAndSet(null);
            if (gate != null) gate.open();
            delegate.close();
        }
    }

    @ParameterizedTest
    @MethodSource("failureCases")
    void failedOrUncertainAppliedCommitKeepsItsOriginalPlanForTheNextEngine(
            GraphEvolutionMode mode, boolean after) throws Exception {
        var fixture = fixture(mode, 1);
        UUID id;
        try (var store = new Store()) {
            store.failApplied.set(after);
            try (var engine = engine(store, fixture)) {
                var handle =
                        engine.submitDurable(fixture.job())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                var failure =
                        assertInstanceOf(
                                DurabilityException.class,
                                assertThrows(
                                                ExecutionException.class,
                                                () ->
                                                        handle.completion()
                                                                .toCompletableFuture()
                                                                .get(8, TimeUnit.SECONDS))
                                        .getCause());
                assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, failure.reason());
                assertFalse(failure.toString().contains("private_"));
                assertNotNull(store.failedApplied.get());
                assertEquals(1, fixture.planners().get());
                assertEquals(0, fixture.factories().get());
                assertTrue(
                        handle.graphEvolutions(8, 65536).operations().stream()
                                .noneMatch(GraphEvolutionSnapshot::accepted));
                var saved = store.load(id).orElseThrow();
                assertFalse(saved.state().terminal());
                assertEquals(
                        after,
                        store.pendingEvents(id, 0, 128).stream()
                                .anyMatch(
                                        event ->
                                                store.failedApplied.get().outbox().stream()
                                                        .anyMatch(
                                                                next ->
                                                                        next.eventId()
                                                                                .equals(
                                                                                        event
                                                                                                .eventId()))));
            }
            try (var engine = engine(store, fixture)) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(1, fixture.planners().get());
                assertEquals(1, fixture.factories().get());
                assertEquals(1, fixture.calls().get());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(0, fixture.oldCalls().get());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("failureCases")
    void freshDurablePlansValidateRecoveryAndHostCheckpointContractsBeforeAdmission(
            GraphEvolutionMode mode, boolean badCodec) throws Exception {
        var validationThread = new AtomicReference<String>();
        var fixture =
                fixture(
                        mode,
                        1,
                        badCodec
                                ? TaskDescriptor.Recovery.REPLAY_SAFE
                                : TaskDescriptor.Recovery.NONE,
                        (configuration, checkpoint) -> {
                            validationThread.set(Thread.currentThread().getName());
                            assertFalse(checkpoint.restoring());
                            assertEquals(1, checkpoint.ownerEpoch());
                            throw new IllegalArgumentException("private_missing_generated_codec");
                        });
        try (var store = new Store();
                var engine = engine(store, fixture)) {
            var handle =
                    engine.submitDurable(fixture.job())
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            var failure = assertInstanceOf(GraphEvolutionException.class, result.cause());
            assertFalse(failure.toString().contains("private_"));
            if (!badCodec)
                assertEquals(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY, failure.reason());
            else {
                assertNotNull(validationThread.get());
                assertTrue(
                        validationThread.get().startsWith("merak-compiler-"),
                        validationThread::get);
            }
            assertEquals(0, fixture.factories().get());
            assertEquals(0, fixture.calls().get());
            assertEquals(0, fixture.oldCalls().get());
            assertTrue(
                    handle.graphEvolutions(8, 65536).operations().stream()
                            .noneMatch(GraphEvolutionSnapshot::accepted));
            assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            assertEquals(RunState.FAILED, store.load(handle.id()).orElseThrow().state());
            eventually(
                    () ->
                            engine.resourceStatistics().admittedNodes() == 0
                                    && engine.resourceStatistics().reservedNodeCells() == 0);
        }
    }

    private static MerakEngine engine(Store store, Fixture fixture) {
        return MerakEngine.createAndStart(
                CONFIG.toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, fixture.graphs()))
                        .build());
    }

    @ParameterizedTest
    @MethodSource("interruptions")
    void interruptionWhileAppliedCommitIsBlockedCannotDispatchUnconfirmedWork(
            GraphEvolutionMode mode, String kind) throws Exception {
        var fixture = fixture(mode, 1);
        UUID id;
        try (var store = new Store()) {
            var gate = new Gate();
            store.appliedGate.set(gate);
            try (var engine = engine(store, fixture)) {
                var handle =
                        engine.submitDurable(
                                        kind.equals("deadline")
                                                ? fixture.job().withTimeout(Duration.ofSeconds(2))
                                                : fixture.job())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                CompletableFuture<Void> suspended = null;
                try {
                    assertTrue(gate.entered.await(8, TimeUnit.SECONDS));
                    assertEquals(0, fixture.factories().get());
                    switch (kind) {
                        case "cancel" -> assertTrue(handle.cancel());
                        case "suspend" -> suspended = engine.suspend(id).toCompletableFuture();
                        case "deadline" -> Thread.sleep(2100);
                        default -> fail("Unknown interruption");
                    }
                    assertEquals(0, fixture.factories().get());
                } finally {
                    gate.open();
                }
                if (suspended != null) {
                    suspended.get(8, TimeUnit.SECONDS);
                    assertInstanceOf(
                            RunSuspendedException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () ->
                                                    handle.completion()
                                                            .toCompletableFuture()
                                                            .get(8, TimeUnit.SECONDS))
                                    .getCause());
                } else {
                    var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                    assertEquals(
                            kind.equals("cancel")
                                    ? MerakJobResult.Status.CANCELLED
                                    : MerakJobResult.Status.TIMED_OUT,
                            result.status());
                    assertEquals(
                            kind.equals("cancel") ? RunState.CANCELLED : RunState.TIMED_OUT,
                            store.load(id).orElseThrow().state());
                }
                assertEquals(0, fixture.factories().get());
                assertEquals(0, fixture.oldCalls().get());
                eventually(
                        () ->
                                engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
            }
            if (kind.equals("suspend"))
                try (var engine = engine(store, fixture)) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(1, fixture.planners().get());
                    assertEquals(1, fixture.calls().get());
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .status());
                    assertTrue(
                            handle.completion()
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .isSucceed());
                    assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                }
        }
    }

    private static Stream<Arguments> holdCases() {
        return Stream.of(false, true)
                .flatMap(
                        region ->
                                Stream.of(false, true)
                                        .map(release -> Arguments.of(region, release)));
    }

    @SuppressWarnings("unchecked")
    private static Values object(Object value) {
        return Values.copyOf((Map<String, Object>) value);
    }

    private static Values with(Values data, String key, Object value) {
        var fields = new LinkedHashMap<>(data.asMap());
        if (value == null) fields.remove(key);
        else fields.put(key, value);
        return Values.copyOf(fields);
    }

    private static StoredRun corruptRegionContext(StoredRun saved, String corruption) {
        var owner = object(saved.checkpoint().get("owner").orElseThrow());
        if (corruption.startsWith("candidate")) {
            var controls = new ArrayList<Object>((List<?>) owner.get("controls").orElseThrow());
            int index =
                    java.util.stream.IntStream.range(0, controls.size())
                            .filter(
                                    n ->
                                            object(controls.get(n))
                                                    .require("kind", String.class)
                                                    .equals("EVOLUTION"))
                            .findFirst()
                            .orElseThrow();
            var control = object(controls.get(index));
            var state = object(control.get("state").orElseThrow());
            var candidate = object(((List<?>) state.get("candidate").orElseThrow()).get(0));
            state =
                    corruption.endsWith("downgrade")
                            ? with(state, "formatVersion", 3)
                            : with(
                                    state,
                                    "candidate",
                                    List.of(
                                            with(
                                                            candidate,
                                                            "retiredRegions",
                                                            corruptedRegions(corruption))
                                                    .asMap()));
            controls.set(index, with(control, "state", state.asMap()).asMap());
            owner = with(owner, "controls", controls);
        } else {
            var evolution = object(owner.get("evolution").orElseThrow());
            var operations = object(evolution.get("operations").orElseThrow());
            var entries =
                    new ArrayList<Object>((List<?>) operations.get("operations").orElseThrow());
            var entry = object(entries.get(0));
            var admission = object(((List<?>) entry.get("admission").orElseThrow()).get(0));
            if (corruption.endsWith("downgrade")) operations = with(operations, "formatVersion", 2);
            else {
                entries.set(
                        0,
                        with(
                                        entry,
                                        "admission",
                                        List.of(
                                                with(
                                                                admission,
                                                                "retiredRegions",
                                                                corruptedRegions(corruption))
                                                        .asMap()))
                                .asMap());
                operations = with(operations, "operations", entries);
            }
            owner =
                    with(
                            owner,
                            "evolution",
                            with(evolution, "operations", operations.asMap()).asMap());
        }
        return new StoredRun(
                saved.runId(),
                saved.revision(),
                saved.ownerEpoch(),
                saved.graph(),
                saved.codec(),
                saved.createdAt(),
                saved.deadline(),
                saved.state(),
                saved.suspended(),
                with(saved.checkpoint(), "owner", owner.asMap()));
    }

    private static Object corruptedRegions(String corruption) {
        return corruption.endsWith("missing")
                ? null
                : corruption.endsWith("duplicate")
                        ? List.of("future", "future")
                        : List.of("unknown");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {
                "allow",
                "candidate_downgrade",
                "candidate_missing",
                "candidate_unknown",
                "candidate_duplicate",
                "admission_downgrade",
                "admission_missing",
                "admission_unknown",
                "admission_duplicate"
            })
    void consumedRegionContextSurvivesFrozenAndAppliedTakeoversAndRejectsTamperingBeforeClaim(
            String scenario) throws Exception {
        var planners = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var calls = new AtomicInteger();
        var checks = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var leaf = new TaskReference("durable.region.leaf", "1");
        var planner = new TaskReference("durable.region.planner", "1");
        var old = new TaskReference("durable.region.old", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(leaf),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "region.finish",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            WAIT,
                                                            1024));
                                        })
                        .registerVersion(
                                descriptor(old), ignored -> context -> oldCalls.incrementAndGet());
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("durable.region.permission", "1"),
                        Duration.ofSeconds(15),
                        Optional.empty(),
                        request -> {
                            if (request.stage() == GraphEvolutionAuthorization.Stage.BEFORE_APPLY
                                    && checks.getAndIncrement() == 0) {
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .authorization(authorization)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                leaf.type(),
                                                                "version",
                                                                leaf.version())))))
                        .build();
        tasks.registerVersion(
                descriptor(planner),
                (ResumableTaskFactory)
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            planners.incrementAndGet();
                                            return context.evolution()
                                                    .prepareEvolution(
                                                            PrepareEvolutionRequest.region(
                                                                    0, "future"))
                                                    .thenApply(
                                                            hold ->
                                                                    TaskOutcome.evolving(
                                                                            Values.empty(),
                                                                            Values.empty(),
                                                                            GraphEvolutionRequest
                                                                                    .patch(
                                                                                            "consumed.region",
                                                                                            hold,
                                                                                            patch)));
                                        });
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()))
                        .node("target", List.of(), tasks.bind(old, Values.empty()))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "future",
                                        "planner",
                                        Set.of("target"),
                                        Duration.ofSeconds(25)))
                        .build();
        var graphs = new GraphRegistry();
        var job =
                MerakJob.of(
                                "public.region",
                                graphs.publish("region", "1", "handlers.1", graph, null).graph())
                        .withTimeout(Duration.ofSeconds(35));
        UUID id;
        try (var store = new Store()) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
                id = handle.id();
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                assertEquals(0, calls.get());
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            for (int turn = 0; turn < 2; turn++) {
                boolean corrupt =
                        turn == 0 && scenario.startsWith("candidate")
                                || turn == 1 && scenario.startsWith("admission");
                var saved = store.delegate.load(id).orElseThrow();
                int claims = store.claims.get();
                if (corrupt) store.loaded.set(value -> corruptRegionContext(value, scenario));
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var pending = engine.resume(id).toCompletableFuture();
                    if (corrupt) {
                        var failure =
                                assertInstanceOf(
                                        DurabilityException.class,
                                        assertThrows(
                                                        ExecutionException.class,
                                                        () -> pending.get(8, TimeUnit.SECONDS))
                                                .getCause());
                        assertEquals(
                                DurabilityException.Reason.INVALID_CHECKPOINT, failure.reason());
                        assertEquals(claims, store.claims.get());
                        assertEquals(saved, store.delegate.load(id).orElseThrow());
                        assertEquals(0, engine.resourceStatistics().admittedNodes());
                        assertEquals(turn, calls.get());
                        return;
                    }
                    var handle = pending.get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(1, planners.get());
                    assertEquals(1, calls.get());
                    assertEquals(0, oldCalls.get());
                    assertTrue(
                            handle.effectivePlan("/").orElseThrow().evolutionRegions().isEmpty());
                    assertEquals(1, handle.topologySnapshot("/", -1).orElseThrow().revision());
                    if (turn == 0)
                        engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .status());
                        assertTrue(
                                handle.completion()
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .isSucceed());
                    }
                }
            }
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @MethodSource("failureCases")
    void actualAgentPlansAndApprovalsSurvivePublicTakeoversWithoutRepeatingModelsOrBudget(
            GraphEvolutionMode mode, boolean approval) throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var queries = new AtomicInteger();
        var stages = new CopyOnWriteArrayList<AgentGraphAuthorizationRequest.Stage>();
        var leaf = new TaskReference("public.agent.leaf", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(leaf),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "agent.generated.finish",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            WAIT,
                                                            1024));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "new",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("execute")
                                        : List.of(),
                                "tasks",
                                List.of(Map.of("type", leaf.type(), "version", leaf.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "public.agent.plan", 0, GraphPatch.builder().addNode(node).build())
                        : new GraphEvolutionRequest(
                                "public.agent.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        ReconcilingModelClient client =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("public.agent.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        queries.incrementAndGet();
                        throw new AssertionError("Committed model response was queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int call = models.incrementAndGet();
                        if (call == 2) {
                            var feedback =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("kind")
                                                                            .filter(
                                                                                    "graphPlan"
                                                                                            ::equals)
                                                                            .isPresent())
                                            .findFirst()
                                            .orElseThrow()
                                            .content();
                            assertEquals("COMPLETED", feedback.require("status", String.class));
                            assertEquals(mode.name(), feedback.require("mode", String.class));
                            assertTrue(feedback.get("outputs").isPresent());
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        call == 1
                                                ? new AgentAction.EvolveGraph(proposal)
                                                : new AgentAction.Finish(Values.of("answer", 42)),
                                        new ModelResponse.Usage(2, 3, 0)));
                    }
                };
        var authorization =
                new AgentGraphAuthorizationPolicy(
                        new TaskReference("public.agent.permission", "1"),
                        Set.of("graph.execute"),
                        approval,
                        request -> {
                            stages.add(request.stage());
                            return true;
                        });
        var definition =
                new AgentDefinition(
                                new TaskReference("public.agent.model", "1"),
                                client,
                                Values.empty(),
                                "rules",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of("graph.execute"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(
                                AgentGraphPolicy.of(policy).withAuthorization(authorization));
        var graphs = new GraphRegistry();
        var published =
                graphs.publish(
                        "agent.public", "1", "handlers.1", AgentJobs.graph(definition), null);
        var job =
                AgentJobs.job("public.agent", published, AgentInput.goal("generate and execute"))
                        .withTimeout(Duration.ofSeconds(40));
        UUID id;
        WaitSnapshot original;
        try (var store = new Store()) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
                id = handle.id();
                original = waiting(handle);
                assertEquals(1, models.get());
                assertEquals(approval ? 0 : 1, calls.get());
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    if (turn == 0 && approval) {
                        assertEquals(
                                "graphEvolutionApproval",
                                wait.request().metadata().require("kind", String.class));
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(
                                                wait.event(
                                                        UUID.randomUUID(),
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "approved",
                                                                        true,
                                                                        "contentHash",
                                                                        wait.request()
                                                                                .metadata()
                                                                                .require(
                                                                                        "contentHash",
                                                                                        String
                                                                                                .class)))))
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .status());
                        wait = waiting(handle);
                    }
                    assertEquals(1, models.get());
                    assertEquals(1, calls.get());
                    assertEquals(0, queries.get());
                    if (turn == 0) {
                        original = wait;
                        engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    } else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .status());
                        var result =
                                handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        var agent = AgentResult.from(result.result());
                        assertEquals(42, agent.output().require("answer", Integer.class));
                        assertEquals(2, agent.usage().modelCalls());
                        assertEquals(java.math.BigInteger.TEN, agent.usage().spentTokens());
                        assertEquals(2, models.get());
                        assertEquals(1, calls.get());
                        assertEquals(0, queries.get());
                    }
                }
            assertTrue(stages.contains(AgentGraphAuthorizationRequest.Stage.BEFORE_RECOVERY));
        }
    }

    @ParameterizedTest
    @MethodSource("failureCases")
    void generatedTaskFinalizersRunBeforeTerminalCommitIncludingAfterTakeover(
            GraphEvolutionMode mode, boolean takeover) throws Exception {
        var calls = new AtomicInteger();
        var finalizers = new AtomicInteger();
        var thread = new AtomicReference<String>();
        var leaf = new TaskReference("durable.finalizer.leaf", "1");
        var planner = new TaskReference("durable.finalizer.planner", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(leaf),
                                new FinalizingTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        return (AsyncTask)
                                                context -> {
                                                    calls.incrementAndGet();
                                                    return context.state()
                                                            .compareAndSet(
                                                                    "generated.reservation",
                                                                    0,
                                                                    Values.of("reserved", 5))
                                                            .thenApply(
                                                                    state -> {
                                                                        assertTrue(state.applied());
                                                                        return TaskOutcome.waiting(
                                                                                Values.empty(),
                                                                                Values.empty(),
                                                                                new WaitRequest(
                                                                                        "finalize",
                                                                                        Values
                                                                                                .empty(),
                                                                                        ConfigurationSchema
                                                                                                .anyObject(),
                                                                                        WAIT,
                                                                                        1024));
                                                                    });
                                                };
                                    }

                                    @Override
                                    public Map<String, Values> finalizeCheckpoint(
                                            Values configuration,
                                            TaskCheckpointView checkpoint,
                                            RunState state) {
                                        finalizers.incrementAndGet();
                                        thread.set(Thread.currentThread().getName());
                                        assertEquals(RunState.SUCCEEDED, state);
                                        assertEquals(
                                                new TaskStateSnapshot(1, Values.of("reserved", 5)),
                                                checkpoint
                                                        .taskStates()
                                                        .get("generated.reservation"));
                                        return Map.of(
                                                "generated.reservation", Values.of("reserved", 0));
                                    }
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
                                        : List.of(),
                                "tasks",
                                List.of(Map.of("type", leaf.type(), "version", leaf.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "finalizer.plan", 0, GraphPatch.builder().replaceNode(node).build())
                        : new GraphEvolutionRequest(
                                "finalizer.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        tasks.registerVersion(
                descriptor(planner), ignored -> context -> context.requestGraphEvolution(proposal));
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node("future", List.of("planner"), tasks.bind(planner, Values.empty()));
        var graphs = new GraphRegistry();
        var job =
                MerakJob.of(
                                "generated.finalizer",
                                graphs.publish(
                                                "finalizer",
                                                "1",
                                                "handlers.1",
                                                builder.build(),
                                                null)
                                        .graph())
                        .withTimeout(Duration.ofSeconds(35));
        try (var store = new Store()) {
            UUID id;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
                id = handle.id();
                waiting(handle);
                if (takeover) engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                else finishFinalizerRun(store, handle, finalizers, thread);
            }
            if (takeover)
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    waiting(handle);
                    finishFinalizerRun(store, handle, finalizers, thread);
                }
            assertEquals(1, calls.get());
            assertEquals(1, finalizers.get());
        }
    }

    private static void finishFinalizerRun(
            Store store, JobHandle handle, AtomicInteger finalizers, AtomicReference<String> thread)
            throws Exception {
        var gate = new Gate(commit -> commit.next().state().terminal());
        store.appliedGate.set(gate);
        var wait = waiting(handle);
        handle.signal(wait.event(UUID.randomUUID(), Values.empty()));
        try {
            assertTrue(gate.entered.await(8, TimeUnit.SECONDS));
            assertFalse(handle.completion().toCompletableFuture().isDone());
            assertFalse(store.load(handle.id()).orElseThrow().state().terminal());
            assertEquals(
                    new TaskStateSnapshot(1, Values.of("reserved", 5)),
                    handle.taskStateSnapshots().get("generated.reservation"));
        } finally {
            gate.open();
        }
        var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
        assertEquals(
                new TaskStateSnapshot(2, Values.of("reserved", 0)),
                handle.taskStateSnapshots().get("generated.reservation"));
        assertEquals(1, finalizers.get());
        assertTrue(thread.get().startsWith("merak-storage-"), thread::get);
    }

    private static boolean frameworkEvent(StoreCommit commit, String type) {
        return commit.outbox().stream()
                .flatMap(
                        event ->
                                ((List<?>) event.metadata().get("taskEvent").orElse(List.of()))
                                        .stream())
                .map(raw -> (Map<?, ?>) raw)
                .anyMatch(
                        row ->
                                "merak.graph".equals(row.get("namespace"))
                                        && type.equals(row.get("type")));
    }

    @ParameterizedTest
    @MethodSource("holdCases")
    void publicHoldsAndEntryBarriersWaitForCommitAndRebindTheirOriginalExpiry(
            boolean region, boolean release) throws Exception {
        var access = new AtomicReference<GraphEvolutionAccess>();
        var reply = new CompletableFuture<TaskOutcome>();
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var creates = new AtomicInteger();
        var planner = new TaskReference("durable.hold.planner", "1");
        var old = new TaskReference("durable.hold.old", "1");
        var fresh = new TaskReference("durable.hold.fresh", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(old), ignored -> context -> oldCalls.incrementAndGet())
                        .registerVersion(
                                descriptor(fresh),
                                ignored ->
                                        context -> {
                                            newCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        })
                        .registerVersion(
                                descriptor(planner),
                                (ResumableTaskFactory)
                                        ignored ->
                                                (AsyncTask)
                                                        context -> {
                                                            creates.incrementAndGet();
                                                            access.set(context.evolution());
                                                            return reply;
                                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(fresh)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()))
                        .node(
                                "target",
                                region ? List.of() : List.of("planner"),
                                tasks.bind(old, Values.empty()));
        if (region)
            builder.evolutionRegion(
                    new EvolutionRegion(
                            "future", "planner", Set.of("target"), Duration.ofSeconds(20)));
        var graphs = new GraphRegistry();
        var job =
                MerakJob.of(
                                "public.hold",
                                graphs.publish("held", "1", "handlers.1", builder.build(), null)
                                        .graph())
                        .withTimeout(Duration.ofSeconds(30));
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                fresh.type(),
                                                                "version",
                                                                fresh.version())))))
                        .build();
        UUID id;
        PreparedEvolution original;
        try (var store = new Store()) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
                id = handle.id();
                eventually(() -> access.get() != null);
                var before = access.get().snapshot().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertEquals(region ? 1 : 0, before.barriers().size());
                assertEquals(0, oldCalls.get());
                var gate = new Gate(commit -> frameworkEvent(commit, "REGION_HELD"));
                store.appliedGate.set(gate);
                var pending =
                        access.get()
                                .prepareEvolution(
                                        region
                                                ? PrepareEvolutionRequest.region(0, "future")
                                                : new PrepareEvolutionRequest(
                                                        0,
                                                        Set.of("target"),
                                                        Duration.ofSeconds(20),
                                                        null,
                                                        false))
                                .toCompletableFuture();
                try {
                    assertTrue(gate.entered.await(8, TimeUnit.SECONDS));
                    assertFalse(pending.isDone());
                    assertTrue(handle.topologySnapshot("/", -1).orElseThrow().holds().isEmpty());
                } finally {
                    gate.open();
                }
                original = pending.get(8, TimeUnit.SECONDS);
                assertEquals(0, oldCalls.get());
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            access.set(null);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                eventually(() -> access.get() != null);
                assertEquals(2, creates.get());
                var restored =
                        access.get()
                                .snapshot()
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .holds()
                                .values()
                                .iterator()
                                .next();
                assertNotEquals(original.leaseId(), restored.leaseId());
                assertEquals(original.expiresAt(), restored.expiresAt());
                assertEquals(2, restored.owner().ownerEpoch());
                assertFalse(
                        access.get()
                                .release(original.leaseId())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS));
                if (release) {
                    var gate = new Gate(commit -> frameworkEvent(commit, "REGION_RELEASED"));
                    store.appliedGate.set(gate);
                    var pending = access.get().release(restored.leaseId()).toCompletableFuture();
                    try {
                        assertTrue(gate.entered.await(8, TimeUnit.SECONDS));
                        assertFalse(pending.isDone());
                        assertFalse(
                                handle.topologySnapshot("/", -1).orElseThrow().holds().isEmpty());
                    } finally {
                        gate.open();
                    }
                    assertTrue(pending.get(8, TimeUnit.SECONDS));
                    reply.complete(TaskOutcome.empty());
                } else
                    reply.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch("held.plan", restored, patch)));
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(release ? 1 : 0, oldCalls.get());
                assertEquals(release ? 0 : 1, newCalls.get());
                if (!release) assertEquals(42, result.result().get("answer", Integer.class).get());
            }
        } finally {
            reply.complete(TaskOutcome.empty());
        }
    }

    @ParameterizedTest
    @MethodSource("cases")
    void publicPlansWaitForAtomicCommitAndSurviveTwoEngineTakeovers(
            GraphEvolutionMode mode, int size) throws Exception {
        var fixture = fixture(mode, size);
        UUID id;
        WaitSnapshot original;
        GraphEvolutionUsage usage;
        GraphEvolutionSnapshot operation;
        try (var store = new Store()) {
            var gate = new Gate();
            store.appliedGate.set(gate);
            try (var engine = engine(store, fixture)) {
                var handle =
                        engine.submitDurable(fixture.job())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                var completion = handle.completion().toCompletableFuture();
                try {
                    eventually(() -> gate.entered.getCount() == 0 || completion.isDone());
                    assertEquals(
                            0,
                            gate.entered.getCount(),
                            () -> "APPLIED transaction missing: " + completion.getNow(null));
                    assertEquals(0, fixture.factories().get());
                    assertEquals(0, fixture.calls().get());
                    assertEquals(0, fixture.oldCalls().get());
                    assertTrue(
                            handle.graphEvolutions(8, 65536).operations().stream()
                                    .noneMatch(GraphEvolutionSnapshot::accepted));
                    assertEquals(0, handle.topologySnapshot("/", -1).orElseThrow().revision());
                    assertTrue(
                            store.pendingEvents(id, 0, 128).stream()
                                    .noneMatch(
                                            event ->
                                                    gate.candidate.get().outbox().stream()
                                                            .anyMatch(
                                                                    next ->
                                                                            next.eventId()
                                                                                    .equals(
                                                                                            event
                                                                                                    .eventId()))));
                    assertEquals(
                            fixture.job().graphReference().orElseThrow(),
                            gate.candidate.get().next().graph());
                } finally {
                    gate.open();
                }
                original = waiting(handle);
                assertEquals(size, fixture.calls().get());
                assertEquals(size, fixture.factories().get());
                operation = handle.graphEvolutions(8, 65536).operations().get(0);
                assertTrue(operation.accepted());
                assertEquals(
                        mode == GraphEvolutionMode.PATCH_SCOPE
                                ? GraphEvolutionSnapshot.Phase.COMPLETED
                                : GraphEvolutionSnapshot.Phase.APPLIED,
                        operation.phase());
                usage = handle.graphEvolutionUsage().orElseThrow();
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(store.load(id).orElseThrow().suspended());
            }
            for (int turn = 0; turn < 2; turn++)
                try (var engine = engine(store, fixture)) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
                    assertEquals(
                            atEpoch(
                                    operation,
                                    mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : turn + 2),
                            handle.graphEvolutions(8, 65536).operations().get(0));
                    assertEquals(1, fixture.planners().get());
                    assertEquals(size, fixture.calls().get());
                    assertEquals(size, fixture.factories().get());
                    assertEquals(0, fixture.oldCalls().get());
                    if (turn == 0)
                        engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .status());
                        var result =
                                handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                        assertEquals(
                                GraphEvolutionSnapshot.Phase.COMPLETED,
                                handle.graphEvolutions(8, 65536).operations().get(0).phase());
                    }
                }
        }
    }
}
