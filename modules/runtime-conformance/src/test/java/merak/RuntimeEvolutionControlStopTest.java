package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionControlStopTest {
    private static final TaskReference OLD = new TaskReference("old", "1"),
            NEW = new TaskReference("new", "1"),
            CONTROL = new TaskReference("control", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static MerakConfigurator config() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(2)
                .maxMaterializedNodes(3)
                .build();
    }

    private static void state(JobHandle handle, String node, NodeState expected) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
        while (handle.nodeSnapshots().get(node) == null
                || handle.nodeSnapshots().get(node).state() != expected) {
            assertTrue(
                    System.nanoTime() < until,
                    () -> String.valueOf(handle.nodeSnapshots().get(node)));
            Thread.sleep(1);
        }
    }

    private static GraphPatch patch() {
        return GraphPatch.builder()
                .replaceNode(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "target",
                                        "dependsOn",
                                        List.of("planner"),
                                        "tasks",
                                        List.of(Map.of("type", "new", "version", "1")))))
                .build();
    }

    private static GraphEvolutionPolicy policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(NEW)
                .allowStopping(true)
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private record Planner(
            CompletableFuture<GraphEvolutionAccess> access,
            CompletableFuture<TaskOutcome> outcome) {
        Planner() {
            this(new CompletableFuture<>(), new CompletableFuture<>());
        }

        ActorAgentGraph.Builder add(ActorAgentGraph.Builder graph, TaskRegistry tasks) {
            return graph.evolvingNode(
                    "planner",
                    List.of(),
                    policy(tasks),
                    () ->
                            (AsyncTask)
                                    context -> {
                                        access.complete(context.evolution());
                                        return outcome;
                                    });
        }

        CompletionStage<PreparedEvolution> stop() throws Exception {
            return await(access)
                    .prepareEvolution(
                            PrepareEvolutionRequest.stopping(
                                    0, Set.of("target"), Duration.ofSeconds(10)));
        }

        void replace(PreparedEvolution prepared) {
            outcome.complete(
                    TaskOutcome.evolving(
                            Values.empty(),
                            Values.empty(),
                            GraphEvolutionRequest.patch("replace", prepared, patch())));
        }
    }

    private static TaskRegistry tasks(
            java.util.function.Function<Values, ? extends Task> old,
            TaskDescriptor.Effect effect,
            AtomicInteger calls) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                OLD,
                                ConfigurationSchema.anyObject(),
                                effect,
                                effect == TaskDescriptor.Effect.WRITE
                                        ? TaskDescriptor.Recovery.IDEMPOTENT
                                        : TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        old)
                .registerVersion(
                        new TaskDescriptor(
                                NEW,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored ->
                                context -> {
                                    calls.incrementAndGet();
                                    context.setResult("answer", 42);
                                });
    }

    private static void assertReplacement(
            JobHandle handle, MerakJobResult result, AttemptState oldAttempt, AtomicInteger calls) {
        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
        assertEquals(42, result.result().get("answer", Integer.class).get());
        assertEquals(1, calls.get());
        var topology = handle.topologySnapshots().get("/");
        assertEquals(1, topology.revision());
        assertEquals(1, topology.active().get("target").node().identity().generation());
        var retired = topology.retired().values().iterator().next().node();
        assertEquals(NodeState.CANCELLED, retired.state());
        assertEquals(oldAttempt, retired.latestAttempt().orElseThrow().state());
        assertEquals(1, retired.attemptsStarted());
        assertTrue(topology.holds().isEmpty());
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().activeEventWaits() != 0) {
            assertTrue(System.nanoTime() < until);
            Thread.sleep(1);
        }
    }

    @Test
    void stoppingAnEventWaitCancelsItsRegistrationAndAnOldEventCannotWakeTheReplacement()
            throws Exception {
        var calls = new AtomicInteger();
        var planner = new Planner();
        var wait =
                new WaitRequest(
                        "approval",
                        Values.empty(),
                        ConfigurationSchema.anyObject(),
                        Duration.ofSeconds(20),
                        1024);
        var tasks =
                tasks(
                        ignored -> context -> context.requestEventWait(wait),
                        TaskDescriptor.Effect.PURE,
                        calls);
        var graph =
                planner.add(
                                ActorAgentGraph.builder()
                                        .node("target", List.of(), tasks.bind(OLD, Values.empty())),
                                tasks)
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.event", graph));
            state(handle, "target", NodeState.WAITING_EVENT);
            await(await(planner.access()).snapshot());
            var oldWait = handle.waitSnapshots().values().iterator().next();
            var prepared = await(planner.stop());
            assertEquals(PreparedEvolution.StopPhase.CONFIRMED, prepared.stopPhase());
            assertEquals(
                    WaitSnapshot.Phase.CANCELLED,
                    handle.waitSnapshots().get(oldWait.waitId()).phase());
            assertEquals(0, engine.resourceStatistics().activeEventWaits());
            assertNotEquals(
                    EventReceipt.Status.ACCEPTED,
                    await(handle.signal(oldWait.event(UUID.randomUUID(), Values.of("late", 1))))
                            .status());
            planner.replace(prepared);
            assertReplacement(handle, await(handle.completion()), AttemptState.CANCELLED, calls);
            released(engine);
        }
    }

    @Test
    void stoppingRetryBackoffPreservesTheFailureAndCannotIssueAnotherOldAttempt() throws Exception {
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var planner = new Planner();
        var tasks =
                tasks(
                        ignored ->
                                new Task() {
                                    @Override
                                    public void execute(MerakTaskContext context) throws Exception {
                                        oldCalls.incrementAndGet();
                                        throw new RetryableTaskException("retry later");
                                    }
                                },
                        TaskDescriptor.Effect.PURE,
                        calls);
        var retry =
                new RetryPolicy(
                        3,
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        1,
                        0,
                        Duration.ofSeconds(20),
                        Set.of(RetryPolicy.FailureKind.TRANSIENT));
        var graph =
                planner.add(
                                ActorAgentGraph.builder()
                                        .policyNode(
                                                "target",
                                                List.of(),
                                                new NodeExecutionPolicy(
                                                        Duration.ZERO, Duration.ZERO, retry, null),
                                                tasks.bind(OLD, Values.empty())),
                                tasks)
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.retry", graph));
            state(handle, "target", NodeState.RETRY_WAIT);
            var prepared = await(planner.stop());
            assertEquals(
                    AttemptState.FAILED,
                    prepared.members().get("target").node().latestAttempt().orElseThrow().state());
            Thread.sleep(1200);
            assertEquals(1, oldCalls.get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            planner.replace(prepared);
            assertReplacement(handle, await(handle.completion()), AttemptState.FAILED, calls);
            released(engine);
        }
    }

    @Test
    void stoppingRetryWaitStillRequiresTheTimedOutAttemptsSdkAcknowledgement() throws Exception {
        var calls = new AtomicInteger();
        var planner = new Planner();
        var control = new AtomicReference<AsyncTaskControl>();
        var cancelled = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var tasks =
                tasks(
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            control.set(context.control());
                                            context.onCancellation(cancelled::countDown);
                                            return pending;
                                        },
                        TaskDescriptor.Effect.READ_ONLY,
                        calls);
        var retry =
                new RetryPolicy(
                        3,
                        Duration.ofSeconds(3),
                        Duration.ofSeconds(3),
                        1,
                        0,
                        Duration.ofSeconds(20),
                        Set.of(RetryPolicy.FailureKind.TIMEOUT));
        var graph =
                planner.add(
                                ActorAgentGraph.builder()
                                        .policyNode(
                                                "target",
                                                List.of(),
                                                new NodeExecutionPolicy(
                                                        Duration.ofMillis(150),
                                                        Duration.ZERO,
                                                        retry,
                                                        null),
                                                tasks.bind(OLD, Values.empty())),
                                tasks)
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.retry.sdk", graph));
            state(handle, "target", NodeState.RETRY_WAIT);
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            var stopped = planner.stop();
            var snapshot = await(await(planner.access()).snapshot());
            assertFalse(stopped.toCompletableFuture().isDone());
            assertEquals(
                    PreparedEvolution.StopPhase.STOPPING,
                    snapshot.holds().values().iterator().next().stopPhase());
            assertEquals(0, calls.get());
            assertTrue(control.get().acknowledgeCancellation());
            var prepared = await(stopped);
            planner.replace(prepared);
            assertReplacement(handle, await(handle.completion()), AttemptState.TIMED_OUT, calls);
            pending.complete(TaskOutcome.result(Values.of("late", -1)));
            released(engine);
        }
    }

    private record ChildFixture(
            ActorAgentGraph graph,
            Planner planner,
            CompletableFuture<Void> entered,
            CompletableFuture<TaskOutcome> sdk,
            AtomicReference<AsyncTaskControl> control,
            CountDownLatch cancelled,
            AtomicInteger calls) {}

    private static ChildFixture child(String kind, TaskDescriptor.Effect effect) {
        var planner = new Planner();
        var entered = new CompletableFuture<Void>();
        var sdk = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskControl>();
        var cancelled = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var tasks =
                tasks(
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            control.set(context.control());
                                            context.onCancellation(cancelled::countDown);
                                            entered.complete(null);
                                            return sdk;
                                        },
                        effect,
                        calls);
        var leaf =
                ActorAgentGraph.builder()
                        .node("leaf", List.of(), tasks.bind(OLD, Values.empty()))
                        .build();
        var builder = ActorAgentGraph.builder();
        if (kind.equals("fanout")) {
            tasks.registerVersion(
                    new TaskDescriptor(
                            CONTROL,
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.PURE,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            merak.graph.TaskDescriptor.StopContract.NONE),
                    ignored ->
                            context ->
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    "children",
                                                    List.of(
                                                            new FanOutItem(
                                                                    "one", Values.empty())))));
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "children",
                            leaf,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    tasks.bind(CONTROL, Values.empty()));
        } else if (kind.equals("loop")) {
            tasks.registerVersion(
                    new TaskDescriptor(
                            CONTROL,
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.PURE,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            merak.graph.TaskDescriptor.StopContract.NONE),
                    ignored ->
                            context ->
                                    context.requestLoop(
                                            new LoopRequest(
                                                    "rounds",
                                                    Values.empty(),
                                                    java.util.Optional.empty())));
            builder.loopNode(
                    "target",
                    List.of(),
                    new LoopDefinition("rounds", leaf, LoopLimits.defaults()),
                    tasks.bind(CONTROL, Values.empty()));
        } else if (kind.equals("nested")) {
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
                                                    Values.empty(),
                                                    java.util.Optional.empty())));
            var nested =
                    ActorAgentGraph.builder()
                            .loopNode(
                                    "nested",
                                    List.of(),
                                    new LoopDefinition("rounds", leaf, LoopLimits.defaults()),
                                    tasks.bind(inner, Values.empty()))
                            .build();
            tasks.registerVersion(
                    new TaskDescriptor(
                            CONTROL,
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.PURE,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            merak.graph.TaskDescriptor.StopContract.NONE),
                    ignored ->
                            context ->
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    "children",
                                                    List.of(
                                                            new FanOutItem(
                                                                    "one", Values.empty())))));
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "children",
                            nested,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    tasks.bind(CONTROL, Values.empty()));
        } else {
            var doc =
                    GraphDocument.of(
                            Values.copyOf(
                                    Map.of(
                                            "schemaVersion",
                                            1,
                                            "nodes",
                                            List.of(
                                                    Map.of(
                                                            "id",
                                                            "leaf",
                                                            "tasks",
                                                            List.of(
                                                                    Map.of(
                                                                            "type", "old",
                                                                            "version", "1")))))));
            tasks.registerVersion(
                    new TaskDescriptor(
                            CONTROL,
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.PURE,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            merak.graph.TaskDescriptor.StopContract.NONE),
                    ignored ->
                            context ->
                                    context.requestGraphEvolution(
                                            GraphEvolutionRequest.subgraph(
                                                    "inner", doc, Values.empty())));
            var generation =
                    GraphEvolutionPolicy.builder(tasks, "host.1")
                            .allowTask(OLD)
                            .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                            .build();
            builder.evolvingNode(
                    "target", List.of(), generation, tasks.bind(CONTROL, Values.empty()));
        }
        return new ChildFixture(
                planner.add(builder, tasks).build(),
                planner,
                entered,
                sdk,
                control,
                cancelled,
                calls);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop", "evolution", "nested"})
    void stoppingAChildWaitCancelsDescendantsAndWaitsForTheirActualSdkStop(String kind)
            throws Exception {
        var f = child(kind, TaskDescriptor.Effect.READ_ONLY);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.child." + kind, f.graph()));
            await(f.entered());
            state(handle, "target", NodeState.CHILD_WAIT);
            var stopped = f.planner().stop();
            assertTrue(f.cancelled().await(5, TimeUnit.SECONDS));
            assertFalse(stopped.toCompletableFuture().isDone());
            assertEquals(0, f.calls().get());
            assertTrue(f.control().get().acknowledgeCancellation());
            var prepared = await(stopped);
            f.planner().replace(prepared);
            var result = await(handle.completion());
            assertReplacement(handle, result, AttemptState.CANCELLED, f.calls());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            assertTrue(
                    handle.nodeSnapshots().entrySet().stream()
                            .filter(entry -> entry.getKey().endsWith("leaf"))
                            .allMatch(entry -> entry.getValue().state() == NodeState.CANCELLED));
            f.sdk().complete(TaskOutcome.result(Values.of("answer", -1)));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop"})
    void anUnconfirmedWriteDescendantRejectsTheWholeStopWithoutCancellingTheParent(String kind)
            throws Exception {
        var f = child(kind, TaskDescriptor.Effect.WRITE);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.child.denied", f.graph()));
            await(f.entered());
            state(handle, "target", NodeState.CHILD_WAIT);
            var failure = assertThrows(ExecutionException.class, () -> await(f.planner().stop()));
            assertEquals(
                    GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
            assertEquals(1, f.cancelled().getCount());
            assertEquals(NodeState.CHILD_WAIT, handle.nodeSnapshots().get("target").state());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            assertTrue(handle.cancel());
            await(handle.completion());
            f.control().get().acknowledgeCancellation();
            f.sdk().complete(TaskOutcome.result(Values.empty()));
            released(engine);
        }
    }

    @Test
    void replacingAParentRequiresEveryParallelDescendantsStopConfirmation() throws Exception {
        var planner = new Planner();
        var controls = new ConcurrentHashMap<Integer, AsyncTaskControl>();
        var entered = new CountDownLatch(2);
        var cancelled = new CountDownLatch(2);
        var calls = new AtomicInteger();
        var tasks =
                tasks(
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            controls.put(
                                                    context.parameters()
                                                            .require("slot", Integer.class),
                                                    context.control());
                                            context.onCancellation(cancelled::countDown);
                                            entered.countDown();
                                            return new CompletableFuture<>();
                                        },
                        TaskDescriptor.Effect.READ_ONLY,
                        calls);
        tasks.registerVersion(
                new TaskDescriptor(
                        CONTROL,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        context ->
                                context.requestFanOut(
                                        new FanOutRequest(
                                                "children",
                                                List.of(
                                                        new FanOutItem("one", Values.of("slot", 1)),
                                                        new FanOutItem(
                                                                "two", Values.of("slot", 2))))));
        var leaf =
                ActorAgentGraph.builder()
                        .node("leaf", List.of(), tasks.bind(OLD, Values.empty()))
                        .build();
        var graph =
                planner.add(
                                ActorAgentGraph.builder()
                                        .fanOutNode(
                                                "target",
                                                List.of(),
                                                new FanOutDefinition(
                                                        "children",
                                                        leaf,
                                                        FanOutLimits.defaults(),
                                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                                        merak.graph.FanOutDefinition.ResultMode
                                                                .AGGREGATE),
                                                tasks.bind(CONTROL, Values.empty())),
                                tasks)
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.parallel.descendants", graph));
            assertTrue(entered.await(6, TimeUnit.SECONDS));
            var stopped = planner.stop();
            assertTrue(cancelled.await(6, TimeUnit.SECONDS));
            assertTrue(controls.get(1).acknowledgeCancellation());
            await(await(planner.access()).snapshot());
            assertFalse(stopped.toCompletableFuture().isDone());
            assertEquals(0, calls.get());
            assertTrue(controls.get(2).acknowledgeCancellation());
            var prepared = await(stopped);
            planner.replace(prepared);
            assertReplacement(handle, await(handle.completion()), AttemptState.CANCELLED, calls);
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aClosedChildsUnconfirmedOperationRemainsPartOfTheParentStop(boolean readOnly)
            throws Exception {
        var planner = new Planner();
        var entered = new CountDownLatch(2);
        var writeCancelled = new CountDownLatch(1);
        var readCancelled = new AtomicInteger();
        var writeAttempt = new AtomicReference<AttemptIdentity>();
        var controls = new ConcurrentHashMap<String, AsyncTaskControl>();
        var calls = new AtomicInteger();
        var branch = new TaskReference("branch", "1");
        var write = new TaskReference("write", "1");
        var tasks =
                tasks(
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    controls.put("read", context.control());
                                                    context.onCancellation(
                                                            readCancelled::incrementAndGet);
                                                    entered.countDown();
                                                    return new CompletableFuture<>();
                                                },
                                TaskDescriptor.Effect.READ_ONLY,
                                calls)
                        .registerVersion(
                                new TaskDescriptor(
                                        write,
                                        ConfigurationSchema.anyObject(),
                                        readOnly
                                                ? TaskDescriptor.Effect.READ_ONLY
                                                : TaskDescriptor.Effect.WRITE,
                                        readOnly
                                                ? TaskDescriptor.Recovery.REPLAY_SAFE
                                                : TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    controls.put("write", context.control());
                                                    writeAttempt.set(context.attemptIdentity());
                                                    context.onCancellation(
                                                            writeCancelled::countDown);
                                                    entered.countDown();
                                                    return new CompletableFuture<>();
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        branch,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.selectBranches(
                                                        Set.of(
                                                                context.parameters()
                                                                        .require(
                                                                                "kind",
                                                                                String.class))))
                        .registerVersion(
                                new TaskDescriptor(
                                        CONTROL,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.of(
                                                                                        "kind",
                                                                                        "write")),
                                                                        new FanOutItem(
                                                                                "two",
                                                                                Values.of(
                                                                                        "kind",
                                                                                        "read"))))));
        var leaf =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "branch",
                                List.of(),
                                NodeControls.branch(Map.of("read", "read", "write", "write")),
                                tasks.bind(branch, Values.empty()))
                        .node("read", List.of("branch"), tasks.bind(OLD, Values.empty()))
                        .policyNode(
                                "write",
                                List.of("branch"),
                                new NodeExecutionPolicy(
                                        Duration.ofMillis(200),
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        null),
                                tasks.bind(write, Values.empty()))
                        .build();
        var graph =
                planner.add(
                                ActorAgentGraph.builder()
                                        .fanOutNode(
                                                "target",
                                                List.of(),
                                                new FanOutDefinition(
                                                        "children",
                                                        leaf,
                                                        FanOutLimits.defaults(),
                                                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                                                        merak.graph.FanOutDefinition.ResultMode
                                                                .AGGREGATE),
                                                tasks.bind(CONTROL, Values.empty())),
                                tasks)
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.closed.write", graph));
            assertTrue(entered.await(6, TimeUnit.SECONDS));
            assertTrue(writeCancelled.await(6, TimeUnit.SECONDS));
            state(handle, writeAttempt.get().node().path() + "write", NodeState.TIMED_OUT);
            await(await(planner.access()).snapshot());
            assertEquals(NodeState.CHILD_WAIT, handle.nodeSnapshots().get("target").state());
            if (!readOnly) {
                var failure = assertThrows(ExecutionException.class, () -> await(planner.stop()));
                assertEquals(
                        GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                        assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                .reason());
                assertEquals(0, readCancelled.get());
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                assertTrue(handle.cancel());
                await(handle.completion());
                controls.values().forEach(AsyncTaskControl::acknowledgeCancellation);
            } else {
                var stopped = planner.stop();
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (readCancelled.get() == 0) {
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
                assertTrue(controls.get("read").acknowledgeCancellation());
                await(await(planner.access()).snapshot());
                assertFalse(stopped.toCompletableFuture().isDone());
                assertEquals(0, calls.get());
                assertTrue(controls.get("write").acknowledgeCancellation());
                var prepared = await(stopped);
                planner.replace(prepared);
                assertReplacement(
                        handle, await(handle.completion()), AttemptState.CANCELLED, calls);
                assertEquals(
                        NodeState.TIMED_OUT,
                        handle.nodeSnapshots()
                                .get(writeAttempt.get().node().path() + "write")
                                .state());
            }
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sharedGraphOperationLeadershipDeterminesWhichDescendantsMustStop(boolean stopLeader)
            throws Exception {
        var planner = new Planner();
        var entered = new CompletableFuture<Void>();
        var cancelled = new CountDownLatch(1);
        var control = new AtomicReference<AsyncTaskControl>();
        var sdk = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var tasks =
                tasks(
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            control.set(context.control());
                                            context.onCancellation(cancelled::countDown);
                                            entered.complete(null);
                                            return sdk;
                                        },
                        TaskDescriptor.Effect.READ_ONLY,
                        calls);
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "leaf",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type", "old", "version",
                                                                        "1")))))));
        var shared = GraphEvolutionRequest.subgraph("shared", doc, Values.empty());
        String leader = stopLeader ? "target" : "other";
        String follower = stopLeader ? "other" : "target";
        tasks.registerVersion(
                new TaskDescriptor(
                        CONTROL,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        context -> {
                            if (context.nodeId().equals(follower)) await(entered);
                            context.requestGraphEvolution(shared);
                        });
        var generation =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(OLD)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                leader, List.of(), generation, tasks.bind(CONTROL, Values.empty()))
                        .evolvingNode(
                                follower,
                                List.of(),
                                generation,
                                tasks.bind(CONTROL, Values.empty()))
                        .controlledNode(
                                "other.observer",
                                List.of("other"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("other")),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "otherState",
                                                        context.inputOutcomes()
                                                                .get("other")
                                                                .state()
                                                                .name()));
        var graph = planner.add(builder, tasks).build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.shared", graph));
            await(entered);
            state(handle, "target", NodeState.CHILD_WAIT);
            state(handle, "other", NodeState.CHILD_WAIT);
            var stopped = planner.stop();
            if (stopLeader) {
                assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                assertFalse(stopped.toCompletableFuture().isDone());
                assertTrue(control.get().acknowledgeCancellation());
            }
            var prepared = await(stopped);
            if (!stopLeader) assertEquals(1, cancelled.getCount());
            planner.replace(prepared);
            if (!stopLeader) sdk.complete(TaskOutcome.result(Values.empty()));
            var result = await(handle.completion());
            assertReplacement(handle, result, AttemptState.CANCELLED, calls);
            assertEquals(
                    stopLeader ? "CANCELLED" : "SUCCEEDED",
                    result.result().get("otherState", String.class).get());
            if (stopLeader) sdk.complete(TaskOutcome.result(Values.of("late", 1)));
            else assertEquals(1, cancelled.getCount());
            released(engine);
        }
    }
}
