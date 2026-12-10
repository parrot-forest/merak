package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class GeneratedGraphTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static ActorAgentGraph chain(int count, AtomicInteger effects) {
        var graph = ActorAgentGraph.builder();
        for (int i = 0; i < count; i++) {
            int index = i;
            graph.node(
                    "n" + i,
                    i == 0 ? List.of() : List.of("n" + (i - 1)),
                    () ->
                            context -> {
                                effects.incrementAndGet();
                                context.setResult("last", index);
                            });
        }
        return graph.build();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 7, 8, 9})
    void parameterGeneratedGraphsUseTheSamePlanAndHandleZeroNodesExplicitly(int count)
            throws Exception {
        var calls = new AtomicInteger();
        var effects = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var job =
                    MerakJob.generated(
                                    "generated",
                                    parameters -> {
                                        assertTrue(
                                                Thread.currentThread()
                                                        .getName()
                                                        .startsWith("merak-compiler-"));
                                        assertThrows(
                                                UnsupportedOperationException.class,
                                                () -> parameters.asMap().clear());
                                        calls.incrementAndGet();
                                        return chain(
                                                parameters.require("count", Integer.class),
                                                effects);
                                    })
                            .withParameters(Values.of("count", count))
                            .withTimeout(Duration.ofSeconds(5));
            var handle = engine.submit(job);
            var result = handle.await();
            assertEquals(1, calls.get());
            assertEquals(count, effects.get());
            if (count == 0) {
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertInstanceOf(IllegalArgumentException.class, result.cause());
                assertTrue(handle.plan().isEmpty());
            } else {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(count, result.outputs().size());
                assertEquals(count - 1, result.result().get("last", Integer.class).get());
                assertEquals(chain(count, new AtomicInteger()).plan(), handle.plan().orElseThrow());
                assertTrue(engine.submit(job).await().isSucceed());
                assertEquals(2, calls.get());
                assertEquals(count * 2, effects.get());
            }
            assertEquals(0, engine.resourceStatistics().admittedNodes());
        }
    }

    @Test
    void codeJsonStrategyAndGeneratorProduceComparablePlansAndEquivalentResults() throws Exception {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("source", "1"),
                                config -> context -> context.setOutputInteger("n", 21))
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("double", "1"),
                                config ->
                                        context ->
                                                context.setOutputInteger(
                                                        "n",
                                                        context.inputIsInteger(0, "n").get() * 2))
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("finish", "1"),
                                config ->
                                        context ->
                                                context.setResultInteger(
                                                        "answer",
                                                        context.inputIsInteger(7, "n").get()));
        var code =
                ActorAgentGraph.builder()
                        .node(
                                "node.0",
                                List.of(),
                                registry.bind(
                                        new merak.graph.TaskReference("source", "1"),
                                        Values.empty()))
                        .node(
                                "node.7",
                                List.of("node.0"),
                                registry.bind(
                                        new merak.graph.TaskReference("double", "1"),
                                        Values.empty()))
                        .node(
                                "node.-1",
                                List.of("node.7"),
                                registry.bind(
                                        new merak.graph.TaskReference("finish", "1"),
                                        Values.empty()))
                        .build();
        var json =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"node.0","tasks":[{"type":"source","version":"1"}]},
                {"id":"node.7","dependsOn":["node.0"],"tasks":[{"type":"double","version":"1"}]},
                {"id":"node.-1","dependsOn":["node.7"],"tasks":[{"type":"finish","version":"1"}]}]}
                """);
        assertEquals(code.plan(), json.plan());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            for (var job :
                    List.of(
                            MerakJob.of("code", code),
                            MerakJob.of("json", json),
                            MerakJob.generated("generated", parameters -> code),
                            MerakEngineTest.job(
                                    engine, MerakEngineTest.DoubleValue.TASK_TYPE, 21))) {
                var handle = engine.submit(job);
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertTrue(code.plan().sameStructure(handle.plan().orElseThrow()));
            }
        }
    }

    @Test
    void generatedRunPinsSubmittedParametersGeneratorAndReturnedDefinition() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var taskEntered = new CountDownLatch(1);
        var taskRelease = new CountDownLatch(1);
        var builder = new AtomicReference<ActorAgentGraph.Builder>();
        var parameter = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var job =
                    MerakJob.generated(
                                    "snapshot",
                                    values -> {
                                        parameter.set(values.require("count", Integer.class));
                                        entered.countDown();
                                        try {
                                            if (!release.await(5, TimeUnit.SECONDS))
                                                throw new AssertionError("not released");
                                        } catch (InterruptedException failure) {
                                            throw new AssertionError(failure);
                                        }
                                        var graph =
                                                ActorAgentGraph.builder()
                                                        .node(
                                                                "root",
                                                                List.of(),
                                                                () ->
                                                                        context -> {
                                                                            taskEntered.countDown();
                                                                            taskRelease.await();
                                                                        });
                                        builder.set(graph);
                                        return graph.build();
                                    })
                            .withParameters(Values.of("count", 7));
            var handle = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(handle.plan().isEmpty());
            job.setParamInteger("count", 99);
            job.setGraphGenerator(
                    values -> {
                        throw new AssertionError("source changed after submission");
                    });
            release.countDown();
            assertTrue(taskEntered.await(5, TimeUnit.SECONDS));
            var plan = handle.plan().orElseThrow();
            builder.get().node("late", List.of(), () -> context -> fail("late node"));
            taskRelease.countDown();
            assertTrue(handle.await().isSucceed());
            assertSame(plan, handle.plan().orElseThrow());
            assertEquals(1, plan.nodes().size());
            assertEquals(7, parameter.get());
        } finally {
            release.countDown();
            taskRelease.countDown();
        }
    }

    @Test
    void rejectedExpandedOrFailedGeneratedGraphsNeverStartTasksAndReleaseAdmission()
            throws Exception {
        var effects = new AtomicInteger();
        var failure = new AssertionError("generator failure");
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(32)
                                .maxActiveJobs(8)
                                .maxNodesPerRun(2)
                                .build())) {
            for (GraphGenerator generator :
                    List.<GraphGenerator>of(
                            values -> null,
                            values -> {
                                throw failure;
                            },
                            values -> chain(3, effects))) {
                var handle = engine.submit(MerakJob.generated("failure", generator));
                var result = handle.await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertNotNull(result.cause());
                assertTrue(handle.plan().isEmpty());
                assertEquals(0, engine.resourceStatistics().admittedNodes());
            }
            assertEquals(1, engine.resourceStatistics().nodeAdmissionRejections());
            assertEquals(0, effects.get());
            assertTrue(
                    engine.submit(MerakJob.generated("next", values -> chain(2, effects)))
                            .await()
                            .isSucceed());
            assertEquals(2, effects.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancellationOrDeadlineFencesLateGeneratorWithoutKeepingAPlanOrReadmittingNodes(
            boolean deadline) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var effects = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.generated(
                                            "late",
                                            values -> {
                                                entered.countDown();
                                                while (release.getCount() != 0) {
                                                    try {
                                                        release.await();
                                                    } catch (InterruptedException ignored) {
                                                    }
                                                }
                                                return chain(3, effects);
                                            })
                                    .withTimeout(
                                            deadline
                                                    ? Duration.ofMillis(500)
                                                    : Duration.ofSeconds(5)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(0, engine.resourceStatistics().admittedNodes());
            if (!deadline) assertTrue(handle.cancel());
            assertEquals(
                    deadline ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    handle.await().status());
            release.countDown();
            eventually(() -> engine.runningCompilationCount() == 0);
            assertTrue(handle.plan().isEmpty());
            assertEquals(0, effects.get());
            assertEquals(0, engine.resourceStatistics().admittedNodes());
            assertEquals(0, engine.materializedNodeCount());
        } finally {
            release.countDown();
        }
    }

    @Test
    void generatorCannotBeCombinedWithAnotherGraphSourceAndManualHandlesHaveNoPlan()
            throws Exception {
        var calls = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            for (boolean fixed : List.of(true, false)) {
                var job =
                        MerakJob.generated(
                                "ambiguous",
                                values -> {
                                    calls.incrementAndGet();
                                    return chain(1, calls);
                                });
                if (fixed) job.setGraph(chain(1, calls));
                else job.setJobDSL(new MerakJobDSL());
                var result = engine.submit(job).await();
                assertTrue(result.isFailed());
                assertInstanceOf(IllegalArgumentException.class, result.cause());
            }
            assertEquals(0, calls.get());
        }
        assertThrows(
                IllegalArgumentException.class,
                () -> MerakJob.generated(" ", values -> chain(1, calls)));
        assertThrows(NullPointerException.class, () -> MerakJob.generated("name", null));
    }
}
