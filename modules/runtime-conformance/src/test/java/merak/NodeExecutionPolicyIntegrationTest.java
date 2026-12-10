package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class NodeExecutionPolicyIntegrationTest {
    private static RetryPolicy retry(
            int attempts, Duration delay, Duration elapsed, RetryPolicy.FailureKind... kinds) {
        return new RetryPolicy(attempts, delay, delay, 1, 0, elapsed, Set.of(kinds));
    }

    private static NodeExecutionPolicy policy(RetryPolicy retry) {
        return new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null);
    }

    private static TaskDescriptor pure(String type) {
        return new TaskDescriptor(
                new TaskReference(type, "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static ActorAgentGraph graph(
            NodeExecutionPolicy policy, Function<Values, ? extends Task> factory) {
        var registry = new TaskRegistry().registerVersion(pure("test"), factory);
        return ActorAgentGraph.builder()
                .policyNode(
                        "n",
                        List.of(),
                        policy,
                        registry.bind(new merak.graph.TaskReference("test", "1"), Values.empty()))
                .build();
    }

    private static void eventually(java.util.function.BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        boolean interrupted = false;
        for (; ; )
            try {
                latch.await();
                break;
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private static void assertReleased(MerakEngine engine) {
        eventually(
                () ->
                        engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0
                                && engine.activeJobCount() == 0);
        var stats = engine.resourceStatistics();
        assertEquals(0, stats.admittedNodes());
        assertEquals(0, stats.reservedNodeCells());
        assertEquals(stats.materializationGrants(), stats.materializationReleases());
    }

    @Test
    void retriesRestartEntirePipelineWithFreshContextsTasksAndAttemptIdentities() throws Exception {
        var factories = new AtomicInteger();
        var pre = new AtomicInteger();
        var post = new AtomicInteger();
        var identities = new java.util.concurrent.CopyOnWriteArrayList<AttemptIdentity>();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                pure("first"),
                                config -> {
                                    factories.incrementAndGet();
                                    return new Task() {
                                        public boolean preExecute(MerakTaskContext context) {
                                            pre.incrementAndGet();
                                            return true;
                                        }

                                        public void execute(MerakTaskContext context) {
                                            assertEquals(Values.empty(), context.output());
                                            assertEquals(Values.empty(), context.result());
                                            var attempt = context.attemptIdentity().orElseThrow();
                                            identities.add(attempt);
                                            context.setOutput("attempt", attempt.number());
                                        }

                                        public void postExecute(MerakTaskContext context) {
                                            post.incrementAndGet();
                                        }
                                    };
                                })
                        .registerVersion(
                                pure("second"),
                                config -> {
                                    factories.incrementAndGet();
                                    return new Task() {
                                        public boolean preExecute(MerakTaskContext context) {
                                            pre.incrementAndGet();
                                            return true;
                                        }

                                        public void execute(MerakTaskContext context)
                                                throws Exception {
                                            assertEquals(
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .number(),
                                                    context.output()
                                                            .require("attempt", Long.class));
                                            if (context.attemptIdentity().orElseThrow().number()
                                                    < 3) {
                                                context.setResult("failed_attempt_data", 99);
                                                throw new RetryableTaskException("transient");
                                            }
                                            context.setResult("answer", 42);
                                        }

                                        public void postExecute(MerakTaskContext context) {
                                            post.incrementAndGet();
                                        }
                                    };
                                });
        var definition =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                policy(
                                        retry(
                                                3,
                                                Duration.ofMillis(5),
                                                Duration.ofSeconds(3),
                                                RetryPolicy.FailureKind.TRANSIENT)),
                                registry.bind(
                                        new merak.graph.TaskReference("first", "1"),
                                        Values.empty()),
                                registry.bind(
                                        new merak.graph.TaskReference("second", "1"),
                                        Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            var handle = engine.submit(MerakJob.of("retry_pipeline", definition));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertTrue(result.result().get("failed_attempt_data").isEmpty());
            assertEquals(6, factories.get());
            assertEquals(6, pre.get());
            assertEquals(6, post.get());
            assertEquals(
                    List.of(1L, 2L, 3L), identities.stream().map(AttemptIdentity::number).toList());
            assertEquals(3, identities.stream().map(AttemptIdentity::id).distinct().count());
            assertTrue(
                    identities.stream()
                            .allMatch(value -> value.node().runId().equals(handle.id())));
            assertEquals(3, handle.nodeSnapshots().get("n").attemptsStarted());
            assertReleased(engine);
        }
    }

    @Test
    void defaultsDoNotRetryAndExhaustionKeepsTheLastFailure() throws Exception {
        for (int max : new int[] {1, 3}) {
            var calls = new AtomicInteger();
            var last = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var retries =
                    max == 1
                            ? RetryPolicy.none()
                            : retry(
                                    max,
                                    Duration.ZERO,
                                    Duration.ZERO,
                                    RetryPolicy.FailureKind.TRANSIENT);
            var graph =
                    graph(
                            policy(retries),
                            config ->
                                    new Task() {
                                        public void execute(MerakTaskContext context)
                                                throws Exception {
                                            var failure =
                                                    new RetryableTaskException(
                                                            "failure-" + calls.incrementAndGet());
                                            last.set(failure);
                                            throw failure;
                                        }
                                    });
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var handle = engine.submit(MerakJob.of("exhaustion", graph));
                var result = handle.await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertSame(last.get(), result.cause());
                assertEquals(max, calls.get());
                assertEquals(max, handle.nodeSnapshots().get("n").attemptsStarted());
                assertReleased(engine);
            }
        }
    }

    @Test
    void nonRetryableErrorInterruptionCancellationAndCapacityFailuresNeverRetry() throws Exception {
        for (Throwable failure :
                List.of(
                        new AssertionError("error"),
                        new InterruptedException("interrupted"),
                        new java.util.concurrent.CancellationException("cancelled"),
                        new java.util.concurrent.RejectedExecutionException("capacity"))) {
            var calls = new AtomicInteger();
            var graph =
                    graph(
                            policy(
                                    retry(
                                            3,
                                            Duration.ZERO,
                                            Duration.ZERO,
                                            RetryPolicy.FailureKind.values())),
                            config ->
                                    new Task() {
                                        public void execute(MerakTaskContext context)
                                                throws Exception {
                                            calls.incrementAndGet();
                                            if (failure instanceof Error error) throw error;
                                            throw (Exception) failure;
                                        }
                                    });
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var result = engine.submit(MerakJob.of("not_retryable", graph)).await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertSame(failure, result.cause());
                assertEquals(1, calls.get());
                assertReleased(engine);
            }
        }
    }

    @Test
    void cancellationDuringBackoffStopsTimersAndDoesNotOccupyTheOnlyWorker() throws Exception {
        var calls = new AtomicInteger();
        var graph =
                graph(
                        policy(
                                retry(
                                        3,
                                        Duration.ofSeconds(2),
                                        Duration.ZERO,
                                        RetryPolicy.FailureKind.TRANSIENT)),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) throws Exception {
                                        calls.incrementAndGet();
                                        throw new RetryableTaskException("retry");
                                    }
                                });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            var handle = engine.submit(MerakJob.of("backoff", graph));
            eventually(
                    () ->
                            handle.nodeSnapshots().containsKey("n")
                                    && handle.nodeSnapshots().get("n").state()
                                            == NodeState.RETRY_WAIT);
            var other =
                    ActorAgentGraph.builder()
                            .node(
                                    "quick",
                                    List.of(),
                                    () -> context -> context.setResult("answer", 7))
                            .build();
            assertEquals(
                    7,
                    engine.submit(MerakJob.of("other", other))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertEquals(1, calls.get());
            assertEquals(
                    AttemptState.FAILED,
                    handle.nodeSnapshots().get("n").latestAttempt().orElseThrow().state());
            assertReleased(engine);
        }
    }

    @Test
    void timedOutOldAttemptCannotOverwriteSuccessFromANewAttempt() throws Exception {
        var release = new CountDownLatch(1);
        var finished = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var graph =
                graph(
                        new NodeExecutionPolicy(
                                Duration.ofMillis(150),
                                Duration.ZERO,
                                retry(
                                        2,
                                        Duration.ZERO,
                                        Duration.ofSeconds(3),
                                        RetryPolicy.FailureKind.TIMEOUT),
                                null),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) {
                                        if (calls.incrementAndGet() == 1) {
                                            try {
                                                awaitIgnoringInterrupts(release);
                                                context.setResult("answer", 999);
                                            } finally {
                                                finished.countDown();
                                            }
                                        } else context.setResult("answer", 42);
                                    }
                                });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("late_attempt", graph));
                var result = handle.await();
                assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals(2, calls.get());
                assertEquals(2, handle.nodeSnapshots().get("n").attemptsStarted());
                release.countDown();
                assertTrue(finished.await(3, TimeUnit.SECONDS));
                assertReleased(engine);
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void queueTimeoutPreventsTheRetryFactoryFromRunningBehindAnUncooperativeOldWorker()
            throws Exception {
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var graph =
                graph(
                        new NodeExecutionPolicy(
                                Duration.ofMillis(150),
                                Duration.ofMillis(200),
                                retry(
                                        3,
                                        Duration.ZERO,
                                        Duration.ofSeconds(3),
                                        RetryPolicy.FailureKind.TIMEOUT),
                                null),
                        config -> {
                            calls.incrementAndGet();
                            return new Task() {
                                public void execute(MerakTaskContext context) {
                                    awaitIgnoringInterrupts(release);
                                }
                            };
                        });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("queued_retry", graph));
                var result = handle.await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                var failure = assertInstanceOf(AttemptTimeoutException.class, result.cause());
                assertEquals(AttemptTimeoutException.Phase.QUEUE, failure.phase());
                assertEquals(2, failure.attempt().number());
                assertEquals(1, calls.get());
                assertEquals(NodeState.TIMED_OUT, handle.nodeSnapshots().get("n").state());
                assertEquals(
                        AttemptState.TIMED_OUT,
                        handle.nodeSnapshots().get("n").latestAttempt().orElseThrow().state());
            } finally {
                release.countDown();
            }
            assertReleased(engine);
        }
    }

    @Test
    void nodeRetryBudgetBoundsAnInFlightAttemptAndIsNeverRetried() throws Exception {
        var calls = new AtomicInteger();
        var graph =
                graph(
                        policy(
                                retry(
                                        5,
                                        Duration.ZERO,
                                        Duration.ofMillis(300),
                                        RetryPolicy.FailureKind.TRANSIENT,
                                        RetryPolicy.FailureKind.TIMEOUT)),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) throws Exception {
                                        if (calls.incrementAndGet() == 1)
                                            throw new RetryableTaskException("again");
                                        new CountDownLatch(1).await();
                                    }
                                });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("node_budget", graph));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertEquals(
                    AttemptTimeoutException.Phase.RETRY_BUDGET,
                    assertInstanceOf(AttemptTimeoutException.class, result.cause()).phase());
            assertEquals(2, calls.get());
            assertEquals(NodeState.TIMED_OUT, handle.nodeSnapshots().get("n").state());
            assertReleased(engine);
        }
    }

    @Test
    void retryDelayMustFitBothNodeAndRunRemainingBudgets() throws Exception {
        var calls = new AtomicInteger();
        var failure = new RetryableTaskException("does not fit");
        var graph =
                graph(
                        policy(
                                retry(
                                        4,
                                        Duration.ofSeconds(2),
                                        Duration.ofMillis(100),
                                        RetryPolicy.FailureKind.TRANSIENT)),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) throws Exception {
                                        calls.incrementAndGet();
                                        throw failure;
                                    }
                                });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("node_delay_budget", graph)).await();
            assertSame(failure, result.cause());
            assertEquals(1, calls.get());
            var runGraph =
                    graph(
                            policy(
                                    retry(
                                            4,
                                            Duration.ofSeconds(2),
                                            Duration.ZERO,
                                            RetryPolicy.FailureKind.TRANSIENT)),
                            config ->
                                    new Task() {
                                        public void execute(MerakTaskContext context)
                                                throws Exception {
                                            calls.incrementAndGet();
                                            throw failure;
                                        }
                                    });
            var run =
                    engine.submit(
                                    MerakJob.of("run_delay_budget", runGraph)
                                            .withTimeout(Duration.ofSeconds(1)))
                            .await();
            assertEquals(MerakJobResult.Status.FAILED, run.status());
            assertSame(failure, run.cause());
            assertEquals(2, calls.get());
            assertReleased(engine);
        }
    }

    @Test
    void totalRunDeadlineTakesPrecedenceOverLongerAttemptLimits() throws Exception {
        var entered = new CountDownLatch(1);
        var graph =
                graph(
                        new NodeExecutionPolicy(
                                Duration.ofSeconds(3), Duration.ZERO, RetryPolicy.none(), null),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) throws Exception {
                                        entered.countDown();
                                        new CountDownLatch(1).await();
                                    }
                                });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("total_deadline", graph)
                                    .withTimeout(Duration.ofMillis(500)));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertInstanceOf(java.util.concurrent.TimeoutException.class, result.cause());
            assertFalse(result.cause() instanceof AttemptTimeoutException);
            assertEquals(1, handle.nodeSnapshots().get("n").attemptsStarted());
            assertReleased(engine);
        }
    }

    @Test
    void reusedTaskInstancesAreRejectedBeforeASecondExecution() throws Exception {
        var execute = new AtomicInteger();
        var factories = new AtomicInteger();
        var shared =
                new Task() {
                    public void execute(MerakTaskContext context) throws Exception {
                        execute.incrementAndGet();
                        throw new RetryableTaskException("first");
                    }
                };
        var graph =
                graph(
                        policy(
                                retry(
                                        4,
                                        Duration.ZERO,
                                        Duration.ZERO,
                                        RetryPolicy.FailureKind.TRANSIENT,
                                        RetryPolicy.FailureKind.FAILURE)),
                        config -> {
                            factories.incrementAndGet();
                            return shared;
                        });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("reused_instance", graph));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertTrue(result.cause().getMessage().contains("new instance"));
            assertEquals(1, execute.get());
            assertEquals(2, factories.get());
            assertEquals(2, handle.nodeSnapshots().get("n").attemptsStarted());
            assertReleased(engine);
        }
    }

    @Test
    void nodeBudgetStillExpiresWhenRetryIsReadyButAnotherRunOwnsTheOnlyActorPermit()
            throws Exception {
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var graph =
                graph(
                        policy(
                                retry(
                                        3,
                                        Duration.ofMillis(250),
                                        Duration.ofMillis(900),
                                        RetryPolicy.FailureKind.TRANSIENT)),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) throws Exception {
                                        calls.incrementAndGet();
                                        throw new RetryableTaskException("wait");
                                    }
                                });
        var blocker =
                ActorAgentGraph.builder()
                        .node(
                                "hold",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            new CountDownLatch(1).await();
                                        })
                        .build();
        var conf =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(2)
                        .queueCapacity(16)
                        .maxActiveJobs(4)
                        .maxMaterializedNodes(1)
                        .build();
        try (var engine = MerakEngine.createAndStart(conf)) {
            var handle = engine.submit(MerakJob.of("retry_waiting_permit", graph));
            eventually(
                    () ->
                            handle.nodeSnapshots().containsKey("n")
                                    && handle.nodeSnapshots().get("n").state()
                                            == NodeState.RETRY_WAIT);
            var holding = engine.submit(MerakJob.of("hold_permit", blocker));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                eventually(() -> handle.nodeSnapshots().get("n").state() == NodeState.READY);
                var result = handle.await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertEquals(
                        AttemptTimeoutException.Phase.RETRY_BUDGET,
                        assertInstanceOf(AttemptTimeoutException.class, result.cause()).phase());
                assertEquals(NodeState.TIMED_OUT, handle.nodeSnapshots().get("n").state());
                assertEquals(1, calls.get());
            } finally {
                holding.cancel();
                holding.await();
            }
            assertReleased(engine);
        }
    }

    @Test
    void validationAndNullFactoriesDoNotRetryWhileBusinessPostErrorsKeepThePrimaryCause()
            throws Exception {
        var retries =
                policy(
                        retry(
                                3,
                                Duration.ZERO,
                                Duration.ZERO,
                                RetryPolicy.FailureKind.FAILURE,
                                RetryPolicy.FailureKind.TRANSIENT));
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                pure("contract"),
                                config -> {
                                    calls.incrementAndGet();
                                    return new Task() {
                                        public void execute(MerakTaskContext context) {
                                            context.setOutput("wrong", 1);
                                        }
                                    };
                                });
        var task = registry.bind(new merak.graph.TaskReference("contract", "1"), Values.empty());
        var missing =
                ActorAgentGraph.builder()
                        .configuredNode(
                                "n",
                                List.of(),
                                NodeBindings.builder()
                                        .input(
                                                "required",
                                                ValueBinding.required(
                                                        ValueReference.parameter("missing")))
                                        .build(),
                                retries,
                                task)
                        .build();
        var output =
                ActorAgentGraph.builder()
                        .configuredNode(
                                "n",
                                List.of(),
                                NodeBindings.builder()
                                        .output(
                                                "required",
                                                ValueBinding.required(
                                                        ValueReference.localOutput("missing")))
                                        .build(),
                                retries,
                                task)
                        .build();
        var workerMissing =
                ActorAgentGraph.builder()
                        .node("root", List.of(), () -> context -> {})
                        .configuredNode(
                                "n",
                                List.of("root"),
                                NodeBindings.builder()
                                        .input(
                                                "required",
                                                ValueBinding.required(
                                                        ValueReference.output("root", "missing")))
                                        .build(),
                                retries,
                                task)
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var first = engine.submit(MerakJob.of("missing_input", missing));
            assertEquals(MerakJobResult.Status.FAILED, first.await().status());
            assertTrue(first.nodeSnapshots().isEmpty());
            assertEquals(0, calls.get());
            var worker = engine.submit(MerakJob.of("worker_missing_input", workerMissing));
            assertEquals(MerakJobResult.Status.FAILED, worker.await().status());
            assertEquals(1, worker.nodeSnapshots().get("n").attemptsStarted());
            assertEquals(NodeState.SUCCEEDED, worker.nodeSnapshots().get("root").state());
            assertEquals(0, calls.get());
            var second = engine.submit(MerakJob.of("missing_output", output));
            assertEquals(MerakJobResult.Status.FAILED, second.await().status());
            assertEquals(1, second.nodeSnapshots().get("n").attemptsStarted());
            assertEquals(1, calls.get());
            var nullFactory =
                    engine.submit(
                            MerakJob.of(
                                    "null_factory",
                                    graph(
                                            retries,
                                            config -> {
                                                calls.incrementAndGet();
                                                return null;
                                            })));
            assertInstanceOf(NullPointerException.class, nullFactory.await().cause());
            assertEquals(1, nullFactory.nodeSnapshots().get("n").attemptsStarted());
            assertEquals(2, calls.get());
            var post = new AtomicInteger();
            var last = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var hooks =
                    graph(
                            retries,
                            config ->
                                    new Task() {
                                        public void execute(MerakTaskContext context)
                                                throws Exception {
                                            var failure = new RetryableTaskException("primary");
                                            last.set(failure);
                                            throw failure;
                                        }

                                        public void postExecute(MerakTaskContext context) {
                                            post.incrementAndGet();
                                            throw new IllegalArgumentException("post");
                                        }
                                    });
            var result = engine.submit(MerakJob.of("hook_failures", hooks)).await();
            assertSame(last.get(), result.cause());
            assertEquals(1, result.cause().getSuppressed().length);
            assertEquals("post", result.cause().getSuppressed()[0].getMessage());
            assertEquals(3, post.get());
            assertReleased(engine);
        }
    }

    @Test
    void eachAttemptHasItsOwnCancellationScopeAndSuccessDismissesItsActions() throws Exception {
        var cancelled = new CountDownLatch(1);
        var observed = new java.util.concurrent.CopyOnWriteArrayList<Long>();
        var graph =
                graph(
                        policy(
                                retry(
                                        3,
                                        Duration.ZERO,
                                        Duration.ZERO,
                                        RetryPolicy.FailureKind.TRANSIENT)),
                        config ->
                                new Task() {
                                    public void execute(MerakTaskContext context) throws Exception {
                                        long number =
                                                context.attemptIdentity().orElseThrow().number();
                                        context.onCancellation(
                                                () -> {
                                                    observed.add(number);
                                                    cancelled.countDown();
                                                });
                                        if (number == 1) throw new RetryableTaskException("first");
                                        context.setResult("answer", 42);
                                    }
                                });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("attempt_cancellation", graph)).await();
            assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
            assertTrue(cancelled.await(2, TimeUnit.SECONDS));
            eventually(() -> engine.cancellationStatistics().liveRegistrations() == 0);
            assertEquals(List.of(1L), observed);
            assertEquals(2, engine.cancellationStatistics().registrations());
            assertEquals(1, engine.cancellationStatistics().dispatched());
            assertReleased(engine);
        }
    }

    @Test
    void idempotentWritesUseAStableNodeIdentityAcrossAttemptsButDifferentRunsHaveDifferentKeys()
            throws Exception {
        var writes = new AtomicInteger();
        var external = new java.util.concurrent.ConcurrentHashMap<NodeIdentity, Integer>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("write", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.IDEMPOTENT,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new Task() {
                                            public void execute(MerakTaskContext context)
                                                    throws Exception {
                                                var attempt =
                                                        context.attemptIdentity().orElseThrow();
                                                int stored =
                                                        external.computeIfAbsent(
                                                                attempt.node(),
                                                                ignored -> {
                                                                    writes.incrementAndGet();
                                                                    return 42;
                                                                });
                                                if (attempt.number() == 1)
                                                    throw new RetryableTaskException(
                                                            "Reply lost after the write");
                                                context.setResult("answer", stored);
                                            }
                                        });
        var definition =
                ActorAgentGraph.builder()
                        .policyNode(
                                "write",
                                List.of(),
                                policy(
                                        retry(
                                                2,
                                                Duration.ZERO,
                                                Duration.ZERO,
                                                RetryPolicy.FailureKind.TRANSIENT)),
                                registry.bind(
                                        new merak.graph.TaskReference("write", "1"),
                                        Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var first = engine.submit(MerakJob.of("write_a", definition));
            var second = engine.submit(MerakJob.of("write_b", definition));
            assertEquals(42, first.await().result().get("answer", Integer.class).get());
            assertEquals(42, second.await().result().get("answer", Integer.class).get());
            assertEquals(2, writes.get());
            assertEquals(2, external.size());
            assertEquals(2, first.nodeSnapshots().get("write").attemptsStarted());
            assertEquals(2, second.nodeSnapshots().get("write").attemptsStarted());
            assertNotEquals(first.id(), second.id());
            assertReleased(engine);
        }
    }
}
