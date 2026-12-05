package merak;

import merak.api.*;
import merak.core.dag.*;
import merak.core.dsl.*;
import merak.core.job.JobInfo;
import merak.core.job.JobParameter;
import merak.core.task.TaskFactory;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class ExtensionIsolationTest {
    @merak.annotation.RegisterTask
    public static class DiscoveryProbe extends merak.core.task.strategy.StrategyTask {
        public static final String TASK_TYPE = "discovery_probe_static";
        static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

        public DiscoveryProbe() {
            CONSTRUCTIONS.incrementAndGet();
        }

        @Override
        public String taskType() {
            return "discovery_probe_instance";
        }
    }

    public static class Twice extends MerakEngineTest.DoubleValue {
        public static final String TASK_TYPE = "extension_twice";
    }

    public static class Thrice extends MerakEngineTest.DoubleValue {
        public static final String TASK_TYPE = "extension_thrice";

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
            context.setOutputInteger("n", context.inputIsInteger(0, "n").get() * 3);
        }
    }

    private static MerakConfigurator configuration() {
        return new MerakConfigurator(1, 16, 8).toBuilder().compilerThreads(2).build();
    }

    private static MerakJob parsed(MerakEngine engine, String parser, String scheduler) {
        var job = engine.newJob();
        job.setJobName("isolated");
        job.setParamInteger("n", 21);
        job.setDslParserType(parser);
        job.setDagSchedulerType(scheduler);
        job.setJobDSL(new MerakJobDSL(new Dag()));
        return job;
    }

    private static ExtensionRegistry tasks(Class<? extends merak.core.task.Task> type) {
        return new ExtensionRegistry()
                .registerTask(MerakEngineTest.Begin.class)
                .registerTask(MerakEngineTest.Finish.class)
                .registerTask("value", type);
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void await(CountDownLatch release) {
        try {
            if (!release.await(8, TimeUnit.SECONDS)) throw new AssertionError("not released");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("interrupted");
        }
    }

    @Test
    void twoExplicitRegistriesResolveIdenticalNamesIndependentlyAndFreezeAtEngineStart()
            throws Exception {
        var left =
                tasks(Twice.class)
                        .registerParserFactory(
                                "build",
                                () ->
                                        new DSLParser() {
                                            public Dag parse(MerakJobDSL dsl) {
                                                return MerakEngineTest.dag("isolated", "value");
                                            }
                                        });
        var right =
                tasks(Thrice.class)
                        .registerParserFactory(
                                "build",
                                () ->
                                        new DSLParser() {
                                            public Dag parse(MerakJobDSL dsl) {
                                                return MerakEngineTest.dag("isolated", "value");
                                            }
                                        });
        var config = configuration();
        config.setDefaultDslParserType("build");
        config.validate(left);
        try (var a = MerakEngine.createAndStart(config, left);
                var b = MerakEngine.createAndStart(config, right)) {
            assertEquals(
                    42,
                    a.runJob(parsed(a, "build", "default_dag_scheduler"))
                            .getInteger("answer")
                            .get());
            assertEquals(
                    63,
                    b.runJob(parsed(b, "build", "default_dag_scheduler"))
                            .getInteger("answer")
                            .get());
            left.registerParser("later", dsl -> dsl.getDag());
            left.registerTask("later", Thrice.class);
            assertFalse(a.extensions().hasParser("later"));
            assertFalse(a.extensions().taskTypes().containsKey("later"));
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> a.extensions().registerTask("other", Twice.class));
            assertThrows(
                    UnsupportedOperationException.class, () -> a.extensions().taskTypes().clear());
            var missing = a.runJob(parsed(a, "later", "default_dag_scheduler"));
            assertTrue(missing.isFailed());
            assertTrue(a.runJob(parsed(a, "build", "default_dag_scheduler")).isSucceed());
        }
    }

    private static StaticDAGScheduler scheduler(int value) {
        return new StaticDAGScheduler() {
            @Override
            public void scheduler(JobInfo info, JobParameter parameters) {
                parameters.setInteger("n", value);
                super.scheduler(info, parameters);
            }
        };
    }

    @Test
    void staticCompatibilityOverwritesOnlyAffectNewEnginesAndCannotChangeInflightParsing()
            throws Exception {
        String name = "compat_" + UUID.randomUUID(), alias = "task_" + name;
        MerakEngineTest.registerTasks();
        TaskFactory.registerTypes(Map.of(alias, Twice.class), false);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        MerakEngine.registerDslParser(
                name,
                dsl -> {
                    entered.countDown();
                    await(release);
                    return MerakEngineTest.dag("compat", alias);
                });
        MerakEngine.registerDagScheduler(name, scheduler(7));
        try (var a = MerakEngine.createAndStart(configuration())) {
            var running = a.submit(parsed(a, name, name));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            TaskFactory.registerTypes(Map.of(alias, Thrice.class), false);
            MerakEngine.registerDslParserFactory(
                    name,
                    () ->
                            new DSLParser() {
                                public Dag parse(MerakJobDSL dsl) {
                                    return MerakEngineTest.dag("compat", alias);
                                }
                            });
            MerakEngine.registerDagScheduler(name, scheduler(11));
            try (var b = MerakEngine.createAndStart(configuration())) {
                release.countDown();
                assertEquals(14, running.await().getInteger("answer").get());
                assertEquals(33, b.runJob(parsed(b, name, name)).getInteger("answer").get());
                MerakEngine.registerDslParser(
                        name,
                        dsl -> {
                            throw new AssertionError("new global parser");
                        });
                TaskFactory.unregisterTask(Thrice.class);
                assertEquals(14, a.runJob(parsed(a, name, name)).getInteger("answer").get());
                assertEquals(33, b.runJob(parsed(b, name, name)).getInteger("answer").get());
            }
        } finally {
            release.countDown();
            TaskFactory.unregisterTask(Twice.class);
            TaskFactory.unregisterTask(Thrice.class);
        }
    }

    @Test
    void freshParserAndSchedulerFactoriesAreLazyAndActuallyCompileConcurrently() throws Exception {
        var parserFactories = new AtomicInteger();
        var schedulers = new AtomicInteger();
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var registry =
                new ExtensionRegistry()
                        .registerParserFactory(
                                "parallel",
                                () -> {
                                    parserFactories.incrementAndGet();
                                    return new DSLParser() {
                                        private boolean used;

                                        public Dag parse(MerakJobDSL dsl) {
                                            assertFalse(used);
                                            used = true;
                                            entered.countDown();
                                            await(release);
                                            return dsl.getDag();
                                        }
                                    };
                                })
                        .registerSchedulerFactory(
                                "parallel",
                                () -> {
                                    schedulers.incrementAndGet();
                                    return new StaticDAGScheduler();
                                });
        assertEquals(0, parserFactories.get());
        assertEquals(0, schedulers.get());
        try (var engine = MerakEngine.createAndStart(configuration(), registry)) {
            assertEquals(0, parserFactories.get());
            var first = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 10);
            first.setDslParserType("parallel");
            first.setDagSchedulerType("parallel");
            var second = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 20);
            second.setDslParserType("parallel");
            second.setDagSchedulerType("parallel");
            var a = engine.submit(first);
            var b = engine.submit(second);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(2, engine.runningCompilationCount());
            release.countDown();
            assertEquals(20, a.await().getInteger("answer").get());
            assertEquals(40, b.await().getInteger("answer").get());
            assertEquals(2, parserFactories.get());
            assertEquals(2, schedulers.get());
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void repeatedFactoryInstancesFailBeforeASecondCompilationUsesThem(boolean scheduler)
            throws Exception {
        var registry = new ExtensionRegistry();
        var sameParser = new MerakDSLParser();
        var sameScheduler = new StaticDAGScheduler();
        if (scheduler) registry.registerSchedulerFactory("reuse", () -> sameScheduler);
        else registry.registerParserFactory("reuse", () -> sameParser);
        try (var engine = MerakEngine.createAndStart(configuration(), registry)) {
            var job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 21);
            if (scheduler) job.setDagSchedulerType("reuse");
            else job.setDslParserType("reuse");
            assertTrue(engine.runJob(job).isSucceed());
            var result = engine.runJob(job);
            assertTrue(result.isFailed());
            assertInstanceOf(IllegalStateException.class, result.cause());
            assertTrue(result.outputs().isEmpty());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void singletonCallsAreSerializedAcrossRegistriesAndCancelledLockWaitsNeverInvokeTheExtension(
            boolean scheduler, boolean deadline) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        DSLParser sharedParser =
                new MerakDSLParser() {
                    @Override
                    public Dag parse(MerakJobDSL dsl) {
                        calls.incrementAndGet();
                        entered.countDown();
                        await(release);
                        return super.parse(dsl);
                    }

                    @Override
                    public int hashCode() {
                        throw new AssertionError("business hashCode");
                    }

                    @Override
                    public boolean equals(Object other) {
                        throw new AssertionError("business equals");
                    }
                };
        var sharedScheduler =
                new StaticDAGScheduler() {
                    @Override
                    public void optimize() {
                        calls.incrementAndGet();
                        entered.countDown();
                        await(release);
                    }

                    @Override
                    public int hashCode() {
                        throw new AssertionError("business hashCode");
                    }

                    @Override
                    public boolean equals(Object other) {
                        throw new AssertionError("business equals");
                    }
                };
        var left = new ExtensionRegistry();
        var right = new ExtensionRegistry();
        if (scheduler) {
            left.registerScheduler("shared", sharedScheduler);
            right.registerScheduler("shared", sharedScheduler);
        } else {
            left.registerParser("shared", sharedParser);
            right.registerParser("shared", sharedParser);
        }
        try (var a = MerakEngine.createAndStart(configuration(), left);
                var b = MerakEngine.createAndStart(configuration(), right)) {
            var first = MerakEngineTest.job(a, MerakEngineTest.DoubleValue.TASK_TYPE, 10);
            var second = MerakEngineTest.job(b, MerakEngineTest.DoubleValue.TASK_TYPE, 20);
            if (scheduler) {
                first.setDagSchedulerType("shared");
                second.setDagSchedulerType("shared");
            } else {
                first.setDslParserType("shared");
                second.setDslParserType("shared");
            }
            var running = a.submit(first);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var waiting =
                    b.submit(
                            second.withTimeout(
                                    deadline ? Duration.ofMillis(600) : Duration.ofSeconds(10)));
            eventually(() -> b.runningCompilationCount() == 1);
            if (!deadline) assertTrue(waiting.cancel());
            assertEquals(
                    deadline ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    waiting.await().status());
            eventually(() -> b.runningCompilationCount() == 0);
            assertEquals(1, calls.get());
            release.countDown();
            assertEquals(20, running.await().getInteger("answer").get());
            assertEquals(40, b.runJob(second).getInteger("answer").get());
            assertEquals(2, calls.get());
        } finally {
            release.countDown();
        }
    }

    private static ThreadPoolExecutor pool() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(16));
    }

    @Test
    void
            borrowedThreadsRestoreTheirPreviousScopeAfterErrorsAndTasksCannotMutateGlobalRegistrations()
                    throws Exception {
        var worker = pool();
        var compiler = pool();
        String alias = "scope_" + UUID.randomUUID();
        TaskFactory.registerTypes(Map.of(alias, Thrice.class), false);
        var config =
                new MerakConfigurator(1, 16, 4)
                        .toBuilder()
                                .compilerThreads(1)
                                .compilerQueueCapacity(16)
                                .workerExecutor(worker)
                                .compilerExecutor(compiler)
                                .build();
        var registry =
                new ExtensionRegistry()
                        .registerTask(alias, Twice.class)
                        .registerParser(
                                "error",
                                dsl -> {
                                    throw new AssertionError("expected");
                                });
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "scope",
                                List.of(),
                                () ->
                                        context -> {
                                            assertInstanceOf(
                                                    Twice.class,
                                                    TaskFactory.newTask(alias, "worker").get());
                                            assertFalse(TaskFactory.taskIsRegister(Thrice.class));
                                            assertThrows(
                                                    IllegalStateException.class,
                                                    () ->
                                                            TaskFactory.registerTypes(
                                                                    Map.of(alias, Twice.class),
                                                                    false));
                                            assertThrows(
                                                    IllegalStateException.class,
                                                    () ->
                                                            MerakEngine.registerDslParser(
                                                                    "forbidden",
                                                                    dsl -> dsl.getDag()));
                                            context.setResult("ok", true);
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(config, registry)) {
            assertTrue(engine.runJob(MerakJob.of("scope", graph)).getBoolean("ok").get());
            assertTrue(engine.runJob(parsed(engine, "error", "default_dag_scheduler")).isFailed());
            for (var pool : List.of(worker, compiler))
                assertTrue(
                        pool.submit(
                                        () ->
                                                merak.internal.ExtensionScope.current() == null
                                                        && TaskFactory.newTask(alias, "host").get()
                                                                instanceof Thrice)
                                .get(5, TimeUnit.SECONDS));
        } finally {
            worker.shutdownNow();
            compiler.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(compiler.awaitTermination(5, TimeUnit.SECONDS));
            TaskFactory.unregisterTask(Thrice.class);
        }
    }

    @Test
    void invalidAndFailingExtensionFactoriesAreNeverProbedAtRegistrationOrStartup()
            throws Exception {
        var created = new AtomicInteger();
        var failure = new AssertionError("constructor error");
        var registry =
                new ExtensionRegistry()
                        .registerParserFactory(
                                "null",
                                () -> {
                                    created.incrementAndGet();
                                    return null;
                                })
                        .registerSchedulerFactory(
                                "error",
                                () -> {
                                    created.incrementAndGet();
                                    throw failure;
                                });
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.registerParser("null", dsl -> dsl.getDag()));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.registerParser(" ", dsl -> dsl.getDag()));
        assertThrows(NullPointerException.class, () -> registry.registerParserFactory("bad", null));
        try (var engine = MerakEngine.createAndStart(configuration(), registry)) {
            assertEquals(0, created.get());
            assertInstanceOf(
                    NullPointerException.class,
                    engine.runJob(parsed(engine, "null", "default_dag_scheduler")).cause());
            assertSame(
                    failure, engine.runJob(parsed(engine, "default_dsl_parser", "error")).cause());
            assertEquals(2, created.get());
            assertEquals(0, engine.activeJobCount());
        }
    }

    @Test
    void instanceRegistrationPublishesAtomicallyWithoutCallingFactoriesAndHasOneDuplicateWinner()
            throws Exception {
        var registry = new ExtensionRegistry();
        var winners = new AtomicInteger();
        var gate = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(8);
        var pending = new java.util.ArrayList<Future<?>>();
        try {
            for (int index = 0; index < 40; index++) {
                String name = "parser_" + index;
                pending.add(
                        executor.submit(
                                () -> {
                                    await(gate);
                                    registry.registerParserFactory(
                                            name,
                                            () -> {
                                                throw new AssertionError(
                                                        "factory must not be probed");
                                            });
                                    try {
                                        registry.registerTask("race", Twice.class);
                                        winners.incrementAndGet();
                                    } catch (IllegalArgumentException duplicate) {
                                        assertEquals(
                                                "Duplicate extension name", duplicate.getMessage());
                                    }
                                }));
            }
            var before = registry.snapshot();
            gate.countDown();
            for (var future : pending) future.get(8, TimeUnit.SECONDS);
            assertEquals(1, winners.get());
            assertTrue(before.taskTypes().isEmpty());
            assertFalse(before.hasParser("parser_0"));
            assertEquals(Map.of("race", Twice.class), registry.taskTypes());
            for (int index = 0; index < 40; index++)
                assertTrue(registry.snapshot().hasParser("parser_" + index));
        } finally {
            gate.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void automaticAnnotationDiscoveryOnlyPopulatesTheNewEngineSnapshot() {
        var type = merak.annotation.AnnotationRegistrationContractTest.Counted.class;
        boolean registered = TaskFactory.taskIsRegister(type);
        TaskFactory.unregisterTask(type);
        try (var engine = MerakEngine.createAndStart(configuration())) {
            assertSame(
                    type,
                    engine.extensions()
                            .taskTypes()
                            .get(
                                    merak.annotation.AnnotationRegistrationContractTest.Counted
                                            .TASK_TYPE));
            assertFalse(TaskFactory.taskIsRegister(type));
        } finally {
            if (registered) TaskFactory.registerTask(type, false);
        }
    }

    @Test
    void invalidConfigurationIsRejectedBeforeAnnotationAliasProbeConstruction() {
        int before = DiscoveryProbe.CONSTRUCTIONS.get();
        var invalid = configuration();
        invalid.setWorkerThreads(0);
        try (var engine = new MerakEngine()) {
            assertThrows(IllegalArgumentException.class, () -> engine.startMerakEngine(invalid));
        }
        assertEquals(before, DiscoveryProbe.CONSTRUCTIONS.get());
    }
}
