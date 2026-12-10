package merak;

import io.vavr.control.Try;
import merak.api.*;
import merak.core.dag.Dag;
import merak.api.MerakTaskContext;
import merak.core.task.TaskInputs;
import merak.core.task.TaskOutput;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AsyncStrategyLifecycleTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static <T extends merak.core.task.Task> T named(T task) {
        task.setJobName("strategy_async");
        return task;
    }

    private static SerialPipelineTaskNode<Values> middle(List<merak.core.task.Task> tasks) {
        var node = SerialPipelineTaskNode.<Values>create("middle");
        node.setTaskNodeIndex(7)
                .setInEdgeIndexes(new int[] {0})
                .getOutEdgeIndexes(new int[] {-1})
                .setTaskNode(tasks);
        return node;
    }

    private static Dag dag(List<merak.core.task.Task> tasks) {
        var start = SerialPipelineTaskNode.<Values>create("start");
        start.setStart().getOutEdgeIndexes(new int[] {7});
        start.setTaskNode(
                List.of(
                        named(
                                new MerakStrategyStartTask() {
                                    public void execute(MerakTaskContext context) {
                                        context.setOutput("seed", 21);
                                    }
                                })));
        var end = SerialPipelineTaskNode.<Values>create("end");
        end.setEnd().setInEdgeIndexes(new int[] {7});
        end.setTaskNode(
                List.of(
                        named(
                                new MerakStrategyEndTask() {
                                    public void execute(MerakTaskContext context) {}
                                })));
        return new Dag().addTaskNode(start).addTaskNode(middle(tasks)).addTaskNode(end);
    }

    private static MerakJob strategyJob(MerakEngine engine, Dag dag) {
        var job = engine.newJob();
        job.setJobName("strategy_async");
        job.setJobDSL(new MerakJobDSL(dag));
        return job;
    }

    enum Outcome {
        SUCCESS,
        SKIP,
        VERIFY_FAILURE,
        INPUT_FAILURE,
        PRE_FAILURE,
        START_FAILURE,
        NULL_STAGE,
        STAGE_FAILURE,
        POST_FAILURE,
        BOTH_FAILURES,
        OUTPUT_FAILURE
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void directAndStrategyDagEntriesShareEveryTaskLifecycleOutcome(Outcome outcome)
            throws Exception {
        for (boolean useDag : List.of(false, true)) {
            var trace = new CopyOnWriteArrayList<String>();
            var body = new IllegalStateException("body");
            var post = new IllegalArgumentException("post");
            var task =
                    named(
                            new AsyncStrategyTask() {
                                public Try<Void> verifyBeforeExecute() {
                                    trace.add("verify");
                                    return outcome == Outcome.VERIFY_FAILURE
                                            ? Try.failure(body)
                                            : Try.success(null);
                                }

                                public <T> void onReceiveTaskInputs(
                                        MerakTaskContext context, TaskInputs<T> inputs) {
                                    trace.add("input");
                                    if (outcome == Outcome.INPUT_FAILURE) throw body;
                                }

                                public boolean preExecute(MerakTaskContext context) {
                                    trace.add("pre");
                                    if (outcome == Outcome.PRE_FAILURE) throw body;
                                    return outcome != Outcome.SKIP;
                                }

                                public CompletionStage<TaskOutcome> executeAsync(
                                        AsyncTaskContext context) {
                                    trace.add("async");
                                    if (outcome == Outcome.START_FAILURE) throw body;
                                    if (outcome == Outcome.NULL_STAGE) return null;
                                    if (outcome == Outcome.STAGE_FAILURE
                                            || outcome == Outcome.BOTH_FAILURES)
                                        return CompletableFuture.failedFuture(
                                                new CompletionException(body));
                                    return CompletableFuture.completedFuture(
                                            TaskOutcome.result(Values.of("answer", 42)));
                                }

                                public void postExecute(MerakTaskContext context) {
                                    trace.add("post");
                                    if (outcome == Outcome.POST_FAILURE
                                            || outcome == Outcome.BOTH_FAILURES) throw post;
                                }

                                public <T> void onSendExecuteTaskOutput(
                                        MerakTaskContext context, TaskOutput<T> output) {
                                    trace.add("output");
                                    if (outcome == Outcome.OUTPUT_FAILURE) throw body;
                                }
                            });
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.platformBuilder()
                                    .workerThreads(1)
                                    .build())) {
                var handle =
                        engine.submit(
                                useDag
                                        ? strategyJob(engine, dag(List.of(task)))
                                        : MerakJob.of(
                                                "direct",
                                                ActorAgentGraph.builder()
                                                        .node("named", List.of(), () -> task)
                                                        .build()));
                var result = handle.await();
                List<String> expected =
                        switch (outcome) {
                            case VERIFY_FAILURE -> List.of("verify");
                            case INPUT_FAILURE -> List.of("verify", "input");
                            case PRE_FAILURE -> List.of("verify", "input", "pre");
                            case SKIP -> List.of("verify", "input", "pre", "post", "output");
                            case START_FAILURE,
                                            NULL_STAGE,
                                            STAGE_FAILURE,
                                            POST_FAILURE,
                                            BOTH_FAILURES ->
                                    List.of("verify", "input", "pre", "async", "post");
                            default -> List.of("verify", "input", "pre", "async", "post", "output");
                        };
                assertEquals(expected, trace, "entryDag=" + useDag + ", outcome=" + outcome);
                if (outcome == Outcome.SUCCESS || outcome == Outcome.SKIP) {
                    assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
                    if (outcome == Outcome.SUCCESS)
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                } else {
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    if (outcome == Outcome.NULL_STAGE)
                        assertInstanceOf(NullPointerException.class, result.cause());
                    else assertSame(outcome == Outcome.POST_FAILURE ? post : body, result.cause());
                    if (outcome == Outcome.BOTH_FAILURES)
                        assertArrayEquals(new Throwable[] {post}, body.getSuppressed());
                    assertTrue(result.result().get("answer").isEmpty());
                }
                assertEquals(
                        outcome == Outcome.POST_FAILURE || outcome == Outcome.BOTH_FAILURES ? 1 : 0,
                        handle.cleanupDiagnostics().recorded());
                // 所有验证/pre/发送失败都须解除实例占用，而不是留到下一次运行才发现旧锁。
                try (var execution = task.beginRuntimeExecution()) {
                    assertNotNull(execution);
                }
            }
        }
    }

    @Test
    void mixedLegacyPipelineReleasesTheOnlyWorkerAndPreservesDefaultValuesAndPostWrites()
            throws Exception {
        var stage = new CompletableFuture<TaskOutcome>();
        var request = new AtomicReference<AsyncTaskContext>();
        var trace = new CopyOnWriteArrayList<String>();
        var before =
                named(
                        new MerakStrategyTask() {
                            public boolean preExecute(MerakTaskContext context) {
                                return true;
                            }

                            public void postExecute(MerakTaskContext context) {}

                            public void execute(MerakTaskContext context) {
                                trace.add("before");
                                context.setOutputInteger(7);
                                context.setResultInteger("base", 1);
                            }
                        });
        var async =
                named(
                        new AsyncStrategyTask() {
                            public boolean preExecute(MerakTaskContext context) {
                                trace.add("pre");
                                context.setOutputInteger("pre", 2);
                                return true;
                            }

                            public CompletionStage<TaskOutcome> executeAsync(
                                    AsyncTaskContext context) {
                                trace.add("async");
                                request.set(context);
                                assertEquals(7, context.output().defaultValue());
                                assertEquals(2, context.output().require("pre", Integer.class));
                                assertEquals(
                                        21, context.input("node.0").require("seed", Integer.class));
                                return stage;
                            }

                            public void postExecute(MerakTaskContext context) {
                                assertTrue(
                                        Thread.currentThread()
                                                .getName()
                                                .startsWith("merak-worker-"));
                                trace.add("post");
                                assertEquals(42, context.getResultInteger("answer").get());
                                context.setResultInteger("post", 3);
                            }
                        });
        var tail =
                named(
                        new MerakStrategyTask() {
                            public boolean preExecute(MerakTaskContext context) {
                                return true;
                            }

                            public void postExecute(MerakTaskContext context) {}

                            public void execute(MerakTaskContext context) {
                                trace.add("tail");
                                assertEquals(3, context.result().require("post", Integer.class));
                            }
                        });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .build())) {
            var handle = engine.submit(strategyJob(engine, dag(List.of(before, async, tail))));
            eventually(() -> request.get() != null);
            eventually(
                    () ->
                            handle.nodeSnapshots().get("node.7").state() == NodeState.ASYNC_WAIT
                                    && engine.runningTaskCount() == 0);
            assertEquals(
                    42,
                    engine.submit(
                                    MerakJob.of(
                                            "quick",
                                            ActorAgentGraph.builder()
                                                    .node(
                                                            "q",
                                                            List.of(),
                                                            () ->
                                                                    context ->
                                                                            context.setResult(
                                                                                    "value", 42))
                                                    .build()))
                            .await()
                            .result()
                            .get("value", Integer.class)
                            .get());
            var output = new merak.core.base.ValueMap();
            output.setInteger(9);
            stage.complete(
                    new TaskOutcome(
                            Values.from(output),
                            Values.of("answer", 42),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            var result = handle.await();
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(3, result.result().get("post", Integer.class).get());
            assertEquals(1, result.result().get("base", Integer.class).get());
            assertEquals(List.of("before", "pre", "async", "post", "tail"), trace);
            assertEquals(7, request.get().output().defaultValue());
            assertTrue(request.get().result().get("post").isEmpty());
            assertEquals(1, engine.asyncOperationStatistics().completed());
        }
    }

    @Test
    void cancellationPreservesInstanceGuardUntilPostFinishesAndReportsLateLegacyPostFailure()
            throws Exception {
        var entered = new CountDownLatch(1);
        var postStarted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stage = new CompletableFuture<TaskOutcome>();
        var request = new AtomicReference<AsyncTaskContext>();
        var actions = new AtomicInteger();
        var task =
                named(
                        new AsyncStrategyTask() {
                            public String operationCategory() {
                                return "sdk";
                            }

                            public CompletionStage<TaskOutcome> executeAsync(
                                    AsyncTaskContext context) {
                                request.set(context);
                                context.onCancellation(actions::incrementAndGet);
                                entered.countDown();
                                return stage;
                            }

                            public void postExecute(MerakTaskContext context) {
                                postStarted.countDown();
                                while (release.getCount() > 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                throw new IllegalStateException("legacy late post");
                            }
                        });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(2)
                                .asyncCategoryLimits(Map.of("sdk", 1))
                                .build())) {
            var graph = ActorAgentGraph.builder().node("n", List.of(), () -> task).build();
            var first = engine.submit(MerakJob.of("first", graph));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(Map.of("sdk", 1), engine.asyncOperationStatistics().inFlightByCategory());
            first.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, first.await().status());
            assertTrue(postStarted.await(3, TimeUnit.SECONDS));
            var next = engine.submit(MerakJob.of("overlap", graph));
            assertInstanceOf(IllegalStateException.class, next.await().cause());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertFalse(stage.isDone());
            release.countDown();
            eventually(
                    () ->
                            first.cleanupDiagnostics().recorded() == 1
                                    && engine.asyncStatistics().liveOperations() == 0);
            assertEquals(
                    "legacy late post", first.cleanupDiagnostics().diagnostics().get(0).message());
            assertTrue(first.cleanupDiagnostics().diagnostics().get(0).recordedAfterTerminal());
            eventually(() -> actions.get() == 1);
            assertTrue(request.get().acknowledgeCancellation());
            try (var execution = task.beginRuntimeExecution()) {
                assertNotNull(execution);
            }
        } finally {
            release.countDown();
        }
    }

    static class OpaqueNode extends SerialPipelineTaskNode<Values> {
        private final AtomicInteger calls;

        OpaqueNode(AtomicInteger calls) {
            super("opaque");
            this.calls = calls;
        }

        @Override
        public Try<Void> executeTaskPipeline(MerakTaskContext context) {
            calls.incrementAndGet();
            return super.executeTaskPipeline(context);
        }
    }

    @Test
    void customOpaqueSynchronousPipelineKeepsItsOverrideAndAsyncIsRejectedDuringCompilation()
            throws Exception {
        for (boolean asynchronous : List.of(false, true)) {
            var calls = new AtomicInteger();
            var factories = new AtomicInteger();
            java.util.function.Supplier<merak.core.task.Task> task =
                    () ->
                            asynchronous
                                    ? named(
                                            new AsyncStrategyTask() {
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    fail("Must reject during compilation");
                                                    return null;
                                                }
                                            })
                                    : named(
                                            new MerakStrategyTask() {
                                                public boolean preExecute(
                                                        MerakTaskContext context) {
                                                    return true;
                                                }

                                                public void postExecute(MerakTaskContext context) {}

                                                public void execute(MerakTaskContext context) {
                                                    context.setResult("answer", 42);
                                                }
                                            });
            var base = dag(List.of(task.get()));
            java.util.function.Supplier<OpaqueNode> node =
                    () -> {
                        var instance = new OpaqueNode(calls);
                        instance.setTaskNodeIndex(7)
                                .setInEdgeIndexes(new int[] {0})
                                .getOutEdgeIndexes(new int[] {-1})
                                .setTaskNode(List.of(task.get()));
                        return instance;
                    };
            var definition =
                    new Dag()
                            .addTaskNode(base.getTaskNodes().get(0))
                            .addTaskNode(
                                    node.get(),
                                    () -> {
                                        factories.incrementAndGet();
                                        return node.get();
                                    })
                            .addTaskNode(base.getTaskNodes().get(2));
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.platformBuilder().build())) {
                var result = engine.submit(strategyJob(engine, definition)).await();
                if (asynchronous) {
                    assertInstanceOf(UnsupportedOperationException.class, result.cause());
                    assertEquals(0, factories.get());
                    assertEquals(0, calls.get());
                } else {
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(1, factories.get());
                    assertEquals(1, calls.get());
                }
            }
        }
    }

    static class HookNode extends SerialPipelineTaskNode<Values> {
        final List<String> trace;
        final AtomicInteger resets;

        HookNode(List<String> trace, AtomicInteger resets) {
            super("hook");
            this.trace = trace;
            this.resets = resets;
        }

        @Override
        public void resetInput() {
            resets.incrementAndGet();
            super.resetInput();
        }

        @Override
        public void onInput(int index, Values input) {
            trace.add("node-input");
            assertEquals(21, input.require("seed", Integer.class));
        }

        @Override
        public void onReceiveTaskInputs(MerakTaskContext context, TaskInputs<Values> inputs) {
            trace.add("node-receive");
            context.setOutputInteger("hook", 2);
        }

        @Override
        public void onSendTaskOutput(MerakTaskContext context, TaskOutput<Values> output) {
            trace.add("node-send");
            context.setResultInteger("sent", 1);
        }
    }

    @Test
    void customNodeHooksSurroundTheAsyncPipelineAndInputCleanupRunsOnce() throws Exception {
        var trace = new CopyOnWriteArrayList<String>();
        var resets = new AtomicInteger();
        var runtime = new AtomicReference<HookNode>();
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        java.util.function.Supplier<merak.core.task.Task> task =
                () ->
                        named(
                                new AsyncStrategyTask() {
                                    public CompletionStage<TaskOutcome> executeAsync(
                                            AsyncTaskContext context) {
                                        trace.add("async");
                                        assertEquals(
                                                2, context.output().require("hook", Integer.class));
                                        entered.countDown();
                                        return stage;
                                    }

                                    public void postExecute(MerakTaskContext context) {
                                        trace.add("post");
                                    }
                                });
        java.util.function.Supplier<HookNode> create =
                () -> {
                    var node = new HookNode(trace, resets);
                    node.setTaskNodeIndex(7)
                            .setInEdgeIndexes(new int[] {0})
                            .getOutEdgeIndexes(new int[] {-1})
                            .setTaskNode(List.of(task.get()));
                    return node;
                };
        var base = dag(List.of(task.get()));
        var definition = create.get();
        var source =
                new Dag()
                        .addTaskNode(base.getTaskNodes().get(0))
                        .addTaskNode(
                                definition,
                                () -> {
                                    var instance = create.get();
                                    runtime.set(instance);
                                    return instance;
                                })
                        .addTaskNode(base.getTaskNodes().get(2));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .build())) {
            var handle = engine.submit(strategyJob(engine, source));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(1, resets.get());
            assertEquals(1, runtime.get().getInputs().size());
            assertEquals(0, trace.stream().filter("node-send"::equals).count());
            stage.complete(TaskOutcome.result(Values.of("answer", 42)));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(1, handle.await().result().get("sent", Integer.class).get());
            assertEquals(2, resets.get());
            assertEquals(0, runtime.get().getInputs().size());
            assertNull(definition.getInputs());
            assertEquals(
                    List.of("node-input", "node-receive", "async", "post", "node-send"), trace);
        }
    }

    static class RetryHead extends MerakStrategyTask {
        final AtomicInteger calls;

        RetryHead(AtomicInteger calls) {
            this.calls = calls;
            setJobName("strategy_async");
        }

        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        public void postExecute(MerakTaskContext context) {}

        public void execute(MerakTaskContext context) {
            calls.incrementAndGet();
            if (context.attemptIdentity().orElseThrow().number() == 1)
                context.setResult("old", 999);
        }
    }

    static class RetryBody extends AsyncStrategyTask {
        final CompletableFuture<TaskOutcome> old;
        final CountDownLatch second;
        final AtomicInteger posts;

        RetryBody(CompletableFuture<TaskOutcome> old, CountDownLatch second, AtomicInteger posts) {
            this.old = old;
            this.second = second;
            this.posts = posts;
            setJobName("strategy_async");
        }

        public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
            if (context.attemptIdentity().number() == 1) return old;
            second.countDown();
            return CompletableFuture.completedFuture(TaskOutcome.result(Values.of("answer", 42)));
        }

        public void postExecute(MerakTaskContext context) {
            posts.incrementAndGet();
        }
    }

    @Test
    void declaredStrategyRetryRecreatesTheWholePipelineAndOldStageCannotPublishFailedValues()
            throws Exception {
        var old = new CompletableFuture<TaskOutcome>();
        var second = new CountDownLatch(1);
        var heads = new AtomicInteger();
        var posts = new AtomicInteger();
        var factories = new AtomicInteger();
        java.util.function.Supplier<SerialPipelineTaskNode<Values>> create =
                () -> middle(List.of(new RetryHead(heads), new RetryBody(old, second, posts)));
        var base = dag(create.get().getTaskPipeline());
        var prototype = create.get();
        var declaration =
                new merak.core.dag.StrategyNodeDeclaration(
                        "nodes-1",
                        List.of(
                                new merak.core.dag.StrategyTaskDeclaration(
                                        RetryHead.class,
                                        new TaskDescriptor(
                                                new TaskReference("head", "1"),
                                                ConfigurationSchema.anyObject(),
                                                TaskDescriptor.Effect.PURE,
                                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                                merak.graph.TaskDescriptor.StopContract.NONE),
                                        Values.empty()),
                                new merak.core.dag.StrategyTaskDeclaration(
                                        RetryBody.class,
                                        new TaskDescriptor(
                                                new TaskReference("body", "1"),
                                                ConfigurationSchema.anyObject(),
                                                TaskDescriptor.Effect.READ_ONLY,
                                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                                merak.graph.TaskDescriptor.StopContract.NONE),
                                        Values.empty())),
                        merak.graph.NodeControls.defaults());
        var source =
                new Dag()
                        .addTaskNode(base.getTaskNodes().get(0))
                        .addDeclaredTaskNode(
                                prototype,
                                declaration,
                                frozen -> {
                                    factories.incrementAndGet();
                                    return create.get();
                                })
                        .addTaskNode(base.getTaskNodes().get(2));
        var compiled = StrategyGraphs.compile("strategy_async", source);
        var builder = ActorAgentGraph.builder();
        var policy =
                new NodeExecutionPolicy(
                        Duration.ofMillis(200),
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(5),
                                Set.of(RetryPolicy.FailureKind.TIMEOUT)),
                        null);
        compiled.nodes()
                .values()
                .forEach(
                        node ->
                                builder.configuredNode(
                                        node.id(),
                                        List.copyOf(node.dependencies()),
                                        node.bindings(),
                                        node.id().equals("node.7")
                                                ? policy
                                                : node.executionPolicy(),
                                        node.pipeline()
                                                .toArray(java.util.function.Supplier[]::new)));
        assertEquals(0, factories.get());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("retry", builder.build()));
            assertTrue(second.await(3, TimeUnit.SECONDS));
            var result = handle.await();
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertTrue(result.result().get("old").isEmpty());
            assertEquals(2, factories.get());
            assertEquals(2, heads.get());
            eventually(() -> posts.get() == 2);
            assertEquals(2, handle.nodeSnapshots().get("node.7").attemptsStarted());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            old.complete(TaskOutcome.result(Values.of("old", 999)));
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertSame(result, handle.await());
            assertTrue(result.result().get("old").isEmpty());
        }
    }

    @Test
    void legacyAsyncUsesTheSameContinuationQueueBudgetAndPreservesLatePostAndBorrowedOwnership()
            throws Exception {
        var pool =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(1),
                        runnable -> new Thread(runnable, "strategy-host-worker"));
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var occupied = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var task =
                named(
                        new AsyncStrategyTask() {
                            public CompletionStage<TaskOutcome> executeAsync(
                                    AsyncTaskContext context) {
                                entered.countDown();
                                return stage;
                            }

                            public void postExecute(MerakTaskContext context) {
                                assertEquals(
                                        "strategy-host-worker", Thread.currentThread().getName());
                                posts.incrementAndGet();
                                throw new IllegalStateException("queued legacy post");
                            }
                        });
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ZERO,
                                        Duration.ofMillis(200),
                                        RetryPolicy.none(),
                                        null),
                                () -> task)
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .workerExecutor(pool)
                                .build())) {
            var handle = engine.submit(MerakJob.of("queue", graph).withTimeout(Duration.ZERO));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            eventually(() -> engine.runningTaskCount() == 0);
            pool.submit(
                    () -> {
                        occupied.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    });
            assertTrue(occupied.await(3, TimeUnit.SECONDS));
            pool.submit(() -> {});
            stage.complete(TaskOutcome.result(Values.of("bad", 999)));
            assertEquals(
                    AttemptTimeoutException.Phase.CONTINUATION_QUEUE,
                    assertInstanceOf(AttemptTimeoutException.class, handle.await().cause())
                            .phase());
            assertEquals(0, posts.get());
            release.countDown();
            eventually(() -> engine.asyncStatistics().liveOperations() == 0);
            assertEquals(1, posts.get());
            assertEquals(
                    "queued legacy post",
                    handle.cleanupDiagnostics().diagnostics().get(0).message());
            assertTrue(handle.cleanupDiagnostics().diagnostics().get(0).recordedAfterTerminal());
            assertTrue(handle.await().result().get("bad").isEmpty());
            try (var execution = task.beginRuntimeExecution()) {
                assertNotNull(execution);
            }
        } finally {
            release.countDown();
            assertFalse(pool.isShutdown());
            pool.shutdownNow();
        }
    }

    @Test
    void closingAnOldExecutionPermitCannotReleaseANewerClaim() {
        var task =
                named(
                        new AsyncStrategyTask() {
                            public CompletionStage<TaskOutcome> executeAsync(
                                    AsyncTaskContext context) {
                                return CompletableFuture.completedFuture(TaskOutcome.empty());
                            }
                        });
        var first = task.beginRuntimeExecution();
        first.close();
        var second = task.beginRuntimeExecution();
        first.close();
        assertThrows(IllegalStateException.class, task::beginRuntimeExecution);
        second.close();
        try (var third = task.beginRuntimeExecution()) {
            assertNotNull(third);
        }
        assertThrows(
                UnsupportedOperationException.class,
                () -> merak.internal.TaskLifecycle.executeSynchronously(task, null));
    }

    @Test
    void directEntryUsesOneLifecycleForSuccessSkipAndFailure() throws Exception {
        for (String mode : List.of("success", "skip", "pre", "both")) {
            var trace = new CopyOnWriteArrayList<String>();
            var body = new IllegalStateException("body");
            var post = new IllegalArgumentException("outer post");
            var task =
                    new AsyncStrategyTask() {
                        public boolean preExecute(MerakTaskContext context) {
                            trace.add("outer-pre");
                            context.setResult("seed", 7);
                            if (mode.equals("pre")) throw body;
                            return !mode.equals("skip");
                        }

                        public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
                            trace.add("async");
                            assertEquals(7, context.result().require("seed", Integer.class));
                            return mode.equals("both")
                                    ? CompletableFuture.failedFuture(body)
                                    : CompletableFuture.completedFuture(
                                            TaskOutcome.result(Values.of("answer", 42)));
                        }

                        public void postExecute(MerakTaskContext context) {
                            trace.add("outer-post");
                            if (mode.equals("both")) throw post;
                            context.setResult("outer", 3);
                        }
                    };
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.platformBuilder().build())) {
                var handle =
                        engine.submit(
                                MerakJob.of(
                                        "outer",
                                        ActorAgentGraph.builder()
                                                .node("named", List.of(), () -> task)
                                                .build()));
                var result = handle.await();
                assertEquals(
                        mode.equals("pre")
                                ? List.of("outer-pre")
                                : mode.equals("skip")
                                        ? List.of("outer-pre", "outer-post")
                                        : List.of("outer-pre", "async", "outer-post"),
                        trace);
                if (mode.equals("pre") || mode.equals("both")) {
                    assertSame(body, result.cause());
                    if (mode.equals("both")) {
                        assertArrayEquals(new Throwable[] {post}, body.getSuppressed());
                        assertEquals(1, handle.cleanupDiagnostics().recorded());
                    }
                } else {
                    assertEquals(3, result.result().get("outer", Integer.class).get());
                    assertEquals(7, result.result().get("seed", Integer.class).get());
                    if (mode.equals("success"))
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                }
            }
        }
    }
}
