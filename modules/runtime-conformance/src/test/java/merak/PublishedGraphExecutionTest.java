package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class PublishedGraphExecutionTest {
    public static class BoundStrategy extends MerakStrategyTask {
        @Override
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postExecute(MerakTaskContext context) {}

        @Override
        public void execute(MerakTaskContext context) {
            context.setResult("answer", context.boundInputs().require("n", Integer.class) * 2);
        }
    }

    private static TaskRegistry tasks(AtomicInteger factories) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                new TaskReference("constant", "1"),
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        config -> {
                            factories.incrementAndGet();
                            return context ->
                                    context.setResult(
                                            "answer", config.require("value", Integer.class));
                        });
    }

    private static PublishedGraph publication(TaskRegistry tasks, String version, int value) {
        return PublishedGraph.prepare(
                "answers",
                version,
                "handlers-1",
                ActorAgentGraph.builder()
                        .node(
                                "result",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", value)))
                        .build());
    }

    private static ThreadPoolExecutor compiler() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(16));
    }

    private static void hold(CountDownLatch release) {
        try {
            if (!release.await(8, TimeUnit.SECONDS)) throw new AssertionError("not released");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    @Test
    void queuedSubmissionsPinAliasAtAcceptanceAndReusedJobsResolveTheNextPublishedVersion()
            throws Exception {
        var factories = new AtomicInteger();
        var tasks = tasks(factories);
        var first = publication(tasks, "1", 21);
        var second = publication(tasks, "2", 42);
        var registry = new GraphRegistry().publish(first, "stable").publish(second);
        var pool = compiler();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        pool.submit(
                () -> {
                    entered.countDown();
                    hold(release);
                });
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        var configuration =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(1)
                        .queueCapacity(16)
                        .maxActiveJobs(4)
                        .build()
                        .toBuilder()
                        .compilerThreads(1)
                        .compilerQueueCapacity(16)
                        .compilerExecutor(pool)
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            var job =
                    MerakJob.referenced("alias", registry.selectAlias("answers", "stable"))
                            .withParameters(Values.of("request", "a"));
            var queued = engine.submit(job);
            assertEquals(first.reference(), queued.graphReference().orElseThrow());
            assertTrue(queued.plan().isEmpty());
            registry.activate("stable", second.reference());
            release.countDown();
            assertEquals(21, queued.await().result().get("answer", Integer.class).get());
            assertEquals(
                    first.reference(), queued.plan().orElseThrow().graphReference().orElseThrow());
            assertTrue(
                    queued.events().events().stream()
                            .allMatch(
                                    event ->
                                            event.graphReference()
                                                    .equals(
                                                            java.util.Optional.of(
                                                                    first.reference()))));
            var latest = engine.submit(job);
            assertEquals(42, latest.await().result().get("answer", Integer.class).get());
            assertEquals(second.reference(), latest.graphReference().orElseThrow());
            registry.activate("stable", first.reference());
            assertEquals(
                    21, engine.submit(job).await().result().get("answer", Integer.class).get());
            assertEquals(
                    42,
                    engine.submit(MerakJob.referenced("exact", registry.select(second.reference())))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            assertEquals(4, factories.get());
            assertEquals(first.reference(), queued.graphReference().orElseThrow());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void activeRunAndObserverKeepTheirOriginalGraphAfterPublishAndRollback() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var contract = TaskDescriptor.inMemory("hold", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                contract,
                                config ->
                                        context -> {
                                            entered.countDown();
                                            hold(release);
                                            context.setResult("answer", 7);
                                        });
        var graph =
                ActorAgentGraph.builder()
                        .node("hold", List.of(), tasks.bind(contract.reference(), Values.empty()))
                        .build();
        var first = PublishedGraph.prepare("g", "1", "h", graph);
        var second = PublishedGraph.prepare("g", "2", "h", graph);
        var registry = new GraphRegistry().publish(first, "stable");
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            var job = MerakJob.referenced("active", registry.selectAlias("g", "stable"));
            var handle = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            registry.publish(second, "stable");
            registry.activate("stable", first.reference());
            var terminal = new CountDownLatch(1);
            var observed = new java.util.concurrent.CopyOnWriteArrayList<RunEvent>();
            try (var subscription =
                    handle.observe(
                            event -> {
                                observed.add(event);
                                if (event.state().equals("SUCCEEDED")) terminal.countDown();
                            })) {
                release.countDown();
                assertEquals(7, handle.await().result().get("answer", Integer.class).get());
                assertTrue(terminal.await(5, TimeUnit.SECONDS));
                assertTrue(
                        observed.stream()
                                .allMatch(
                                        event ->
                                                event.graphReference()
                                                        .equals(
                                                                java.util.Optional.of(
                                                                        first.reference()))));
            }
            assertEquals(first.reference(), handle.graphReference().orElseThrow());
            assertSame(second, registry.resolve(second.reference()));
        } finally {
            release.countDown();
        }
    }

    private static String json(GraphReference reference) throws Exception {
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var root = mapper.createObjectNode();
        root.put("schemaVersion", 1);
        root.set("graphRef", mapper.valueToTree(reference));
        return root.toString();
    }

    @Test
    void jsonExactGraphReferenceUsesTheSamePlanFactoriesAndExecutionPath() throws Exception {
        var factories = new AtomicInteger();
        var tasks = tasks(factories);
        var published = publication(tasks, "1", 42);
        var registry = new GraphRegistry().publish(published, "stable");
        var parser =
                new JsonGraphParser(
                        new TaskRegistry(), JsonGraphParser.Limits.defaults(), registry);
        var graph = parser.parse(json(published.reference()));
        assertSame(published.graph(), graph);
        assertEquals(0, factories.get());
        assertEquals(published.graph().plan(), graph.plan());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            var handle = engine.submit(MerakJob.of("json_reference", graph));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(published.reference(), handle.graphReference().orElseThrow());
            assertEquals(1, factories.get());
        }
    }

    @Test
    void referenceJsonRejectsMixedDefinitionsIdentityMismatchAndConfiguredGraphLimitBypass()
            throws Exception {
        var tasks = tasks(new AtomicInteger());
        var published = publication(tasks, "1", 42);
        var registry = new GraphRegistry().publish(published);
        var parser = new JsonGraphParser(tasks, JsonGraphParser.Limits.defaults(), registry);
        String source = json(published.reference());
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> new JsonGraphParser(tasks).parse(source))
                        .getMessage()
                        .startsWith("/graphRef:"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse(source.replace("\"schemaVersion\":1,", "")))
                        .getMessage()
                        .startsWith("/schemaVersion:"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        parser.parse(
                                                source.replace(
                                                        "\"graphRef\":",
                                                        "\"nodes\":[],\"graphRef\":")))
                        .getMessage()
                        .startsWith("/nodes:"));
        var wrong = new GraphReference("answers", "1", 1, "0".repeat(64), "handlers-1");
        assertTrue(
                assertThrows(IllegalArgumentException.class, () -> parser.parse(json(wrong)))
                        .getMessage()
                        .startsWith("/graphRef:"));
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "a",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 1)))
                        .node(
                                "b",
                                List.of("a"),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 2)))
                        .build();
        var large = PublishedGraph.prepare("large", "1", "h", graph);
        registry.publish(large);
        var limited =
                new JsonGraphParser(
                        tasks,
                        JsonGraphParser.Limits.defaults().toBuilder().maxNodes(1).build(),
                        registry);
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> limited.parse(json(large.reference())))
                        .getMessage()
                        .startsWith("/graphRef:"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancellationAndDeadlineRetainPinnedReferenceWithoutExecutingAQueuedPublication(
            boolean deadline) throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var first = publication(tasks, "1", 21);
        var second = publication(tasks, "2", 42);
        var registry = new GraphRegistry().publish(first, "stable").publish(second);
        var pool = compiler();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        pool.submit(
                () -> {
                    entered.countDown();
                    hold(release);
                });
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        var config =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(1)
                        .queueCapacity(16)
                        .maxActiveJobs(4)
                        .build()
                        .toBuilder()
                        .compilerThreads(1)
                        .compilerQueueCapacity(16)
                        .compilerExecutor(pool)
                        .build();
        try (var engine = MerakEngine.createAndStart(config)) {
            var job =
                    MerakJob.referenced("cancel", registry.selectAlias("answers", "stable"))
                            .withTimeout(
                                    deadline ? Duration.ofMillis(500) : Duration.ofSeconds(10));
            var handle = engine.submit(job);
            if (!deadline) assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(
                    deadline ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    result.status());
            assertEquals(first.reference(), handle.graphReference().orElseThrow());
            assertTrue(handle.plan().isEmpty());
            assertEquals(0, calls.get());
            registry.activate("stable", second.reference());
            release.countDown();
            assertEquals(
                    42,
                    engine.submit(job.withTimeout(Duration.ofSeconds(5)))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            assertEquals(1, calls.get());
            assertEquals(first.reference(), handle.graphReference().orElseThrow());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void unknownSelectionAndConflictingSourcesFailBeforeAdmissionAndReleaseOriginalJobMarker()
            throws Exception {
        var registry = new GraphRegistry();
        var job = MerakJob.referenced("unknown", registry.selectAlias("answers", "stable"));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            assertThrows(IllegalArgumentException.class, () -> engine.submit(job));
            assertEquals(0, engine.activeJobCount());
            var pub = publication(tasks(new AtomicInteger()), "1", 21);
            registry.publish(pub, "stable");
            assertEquals(
                    21, engine.submit(job).await().result().get("answer", Integer.class).get());
            var conflict = MerakJob.referenced("conflict", registry.select(pub.reference()));
            conflict.setGraph(pub.graph());
            assertThrows(IllegalArgumentException.class, () -> engine.submit(conflict));
            assertEquals(0, engine.activeJobCount());
            var direct =
                    MerakJob.published("direct", pub)
                            .withParameters(Values.of("x", 1))
                            .withTimeout(Duration.ofSeconds(2));
            assertEquals(pub.reference(), direct.graphReference().orElseThrow());
            assertEquals(
                    21, engine.submit(direct).await().result().get("answer", Integer.class).get());
        }
    }

    @Test
    void generatedPublishedGraphExposesReferenceAfterCompilationWithoutRewritingEarlierEvents()
            throws Exception {
        var pub = publication(tasks(new AtomicInteger()), "1", 42);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            var handle = engine.submit(MerakJob.generated("generated", parameters -> pub.graph()));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(pub.reference(), handle.graphReference().orElseThrow());
            var events = handle.events().events();
            assertTrue(events.get(0).graphReference().isEmpty());
            assertTrue(
                    events.stream()
                            .anyMatch(
                                    event ->
                                            event.graphReference()
                                                    .equals(
                                                            java.util.Optional.of(
                                                                    pub.reference()))));
        }
    }

    @Test
    void versionedStrategySubclassesPublishIdenticalCodeAndJsonDefinitions() throws Exception {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("source", "1"),
                                config -> context -> context.setOutput("n", 21))
                        .registerVersion(
                                TaskDescriptor.inMemory("strategy", "1"),
                                config -> new BoundStrategy());
        var code =
                ActorAgentGraph.builder()
                        .node(
                                "source",
                                List.of(),
                                registry.bind(
                                        new merak.graph.TaskReference("source", "1"),
                                        Values.empty()))
                        .boundNode(
                                "strategy",
                                List.of(),
                                NodeBindings.builder()
                                        .input(
                                                "n",
                                                ValueBinding.required(
                                                        ValueReference.output("source", "n")))
                                        .build(),
                                registry.bind(
                                        new merak.graph.TaskReference("strategy", "1"),
                                        Values.empty()))
                        .build();
        var json =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"source","tasks":[{"type":"source","version":"1"}]},
                {"id":"strategy","tasks":[{"type":"strategy","version":"1"}],
                 "inputBindings":{"n":{"from":"output","node":"source","key":"n"}}}]}
                """);
        assertEquals(code.plan(), json.plan());
        assertEquals(code.plan().definitionHash("h"), json.plan().definitionHash("h"));
        var publication = PublishedGraph.prepare("strategy", "1", "h", json);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            assertEquals(
                    42,
                    engine.submit(MerakJob.published("strategy", publication))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
        }
    }

    @Test
    void selectedGraphIsAdmittedAtAcceptanceAndOverLimitRejectionReleasesItsJobMarker()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "a",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 1)))
                        .node(
                                "b",
                                List.of("a"),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 2)))
                        .build();
        var pub = PublishedGraph.prepare("g", "1", "h", graph);
        var registry = new GraphRegistry().publish(pub, "stable");
        var job = MerakJob.referenced("limits", registry.selectAlias("g", "stable"));
        var limited =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(1)
                        .queueCapacity(16)
                        .maxActiveJobs(2)
                        .maxNodesPerRun(1)
                        .build();
        try (var engine = MerakEngine.createAndStart(limited)) {
            assertThrows(RejectedExecutionException.class, () -> engine.submit(job));
            assertEquals(0, calls.get());
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, engine.resourceStatistics().admittedNodes());
        }
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder().build())) {
            assertEquals(2, engine.submit(job).await().result().get("answer", Integer.class).get());
        }
    }
}
