package example;

import merak.*;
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

@Timeout(45)
class EvolutionCoordinationConsumerTest {
    private static final TaskReference NEW = new TaskReference("consumer.coord.new", "1"),
            PLAN = new TaskReference("consumer.coord.plan", "1"),
            OLD = new TaskReference("consumer.coord.old", "1"),
            WAIT = new TaskReference("consumer.coord.wait", "1");

    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        region -> Stream.of(false, true).map(async -> Arguments.of(region, async)));
    }

    private static TaskDescriptor pure(TaskReference ref) {
        return new TaskDescriptor(
                ref,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                    fail("Durable consumer ended before its wait: " + completion.getNow(null));
                    return null;
                });
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarReplaysCommittedPatchWithItsConsumedOldHoldAfterPublicTakeover(
            boolean region, boolean async) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var plans = new AtomicInteger();
        var fresh = new AtomicInteger();
        var old = new AtomicInteger();
        var waits = new AtomicInteger();
        var savedRequest = new AtomicReference<GraphEvolutionRequest>();
        var savedLease = new AtomicReference<PreparedEvolution>();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("first"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                NEW.type(),
                                                                "version",
                                                                NEW.version())))))
                        .build();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(NEW),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    fresh.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                })
                        .registerVersion(
                                pure(OLD),
                                (ResumableTaskFactory) ignored -> context -> old.incrementAndGet())
                        .registerVersion(
                                pure(WAIT),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    waits.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "consumer.coord.continue",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                });
        tasks.registerVersion(
                pure(PLAN),
                (ResumableTaskFactory)
                        config -> {
                            boolean second = config.require("ordinal", Integer.class) == 2;
                            return async
                                    ? (AsyncTask)
                                            context -> {
                                                plans.incrementAndGet();
                                                if (second)
                                                    return CompletableFuture.completedStage(
                                                            TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    savedRequest.get()));
                                                return context.evolution()
                                                        .prepareEvolution(
                                                                region
                                                                        ? PrepareEvolutionRequest
                                                                                .region(0, "future")
                                                                        : new PrepareEvolutionRequest(
                                                                                0,
                                                                                Set.of("target"),
                                                                                Duration.ofSeconds(
                                                                                        20),
                                                                                null,
                                                                                false))
                                                        .thenApply(
                                                                hold -> {
                                                                    savedLease.set(hold);
                                                                    var request =
                                                                            GraphEvolutionRequest
                                                                                    .patch(
                                                                                            "shared",
                                                                                            hold,
                                                                                            patch);
                                                                    savedRequest.set(request);
                                                                    return TaskOutcome.evolving(
                                                                            Values.empty(),
                                                                            Values.empty(),
                                                                            request);
                                                                });
                                            }
                                    : context -> {
                                        plans.incrementAndGet();
                                        if (second) {
                                            context.requestGraphEvolution(savedRequest.get());
                                            return;
                                        }
                                        var hold =
                                                await(
                                                        context.evolution()
                                                                .prepareEvolution(
                                                                        region
                                                                                ? PrepareEvolutionRequest
                                                                                        .region(
                                                                                                0,
                                                                                                "future")
                                                                                : new PrepareEvolutionRequest(
                                                                                        0,
                                                                                        Set.of(
                                                                                                "target"),
                                                                                        Duration
                                                                                                .ofSeconds(
                                                                                                        20),
                                                                                        null,
                                                                                        false)));
                                        savedLease.set(hold);
                                        var request =
                                                GraphEvolutionRequest.patch("shared", hold, patch);
                                        savedRequest.set(request);
                                        context.requestGraphEvolution(request);
                                    };
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.handlers")
                        .allowTask(NEW)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxOperationsPerRun(1)
                                        .maxValidationAttempts(2)
                                        .build())
                        .holdLimits(new GraphEvolutionHoldLimits(1, 1, 4, Duration.ofSeconds(25)))
                        .build();
        var builder =
                ActorAgentGraph.builder()
                        .node(
                                "target",
                                region ? List.of() : List.of("first"),
                                tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                tasks.bind(PLAN, Values.of("ordinal", 1)))
                        .node("wait", List.of("first", "target"), tasks.bind(WAIT, Values.empty()))
                        .evolvingNode(
                                "second",
                                List.of("wait"),
                                policy,
                                tasks.bind(PLAN, Values.of("ordinal", 2)));
        if (region)
            builder.evolutionRegion(
                    new EvolutionRegion(
                            "future", "first", Set.of("target"), Duration.ofSeconds(20)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("consumer.coord", "1", "consumer.handlers", builder.build(), null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot originalWait;
            GraphEvolutionUsage usage;
            UUID target;
            Optional<java.time.Instant> deadline;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        MerakJob.of("consumer.coord", graph)
                                                .withTimeout(Duration.ofSeconds(40))));
                id = handle.id();
                originalWait = waiting(handle);
                usage = handle.graphEvolutionUsage().orElseThrow();
                target = handle.topologySnapshots().get("/").active().get("target").instanceId();
                deadline = store.load(id).orElseThrow().deadline();
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                assertEquals(1, fresh.get());
                assertEquals(0, old.get());
                assertEquals(1, plans.get());
                await(engine.suspend(id));
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = await(engine.resume(id));
                var wait = waiting(handle);
                assertEquals(originalWait.waitId(), wait.waitId());
                assertEquals(originalWait.expiresAt(), wait.expiresAt());
                assertEquals(deadline, store.load(id).orElseThrow().deadline());
                assertEquals(1, waits.get());
                assertEquals(1, plans.get());
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                assertEquals(savedLease.get().leaseId(), savedRequest.get().holdId());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        await(handle.signal(originalWait.event(UUID.randomUUID(), Values.empty())))
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                .status());
                var result = await(handle.completion());
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(result.outputs().get("first"), result.outputs().get("second"));
                assertEquals(2, plans.get());
                assertEquals(1, fresh.get());
                assertEquals(0, old.get());
                assertEquals(1, waits.get());
                var after = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(usage.proposedOperations(), after.proposedOperations());
                assertEquals(usage.validationAttempts(), after.validationAttempts());
                assertEquals(usage.documentBytes(), after.documentBytes());
                assertEquals(usage.admittedNodes(), after.admittedNodes());
                assertEquals(1, after.appliedOperations());
                assertEquals(0, after.reservedCandidateNodes());
                var topology = handle.topologySnapshots().get("/");
                assertEquals(1, topology.revision());
                assertEquals(target, topology.active().get("target").instanceId());
                assertEquals(1, topology.retired().size());
                assertEquals(1, handle.graphEvolutions(8, 65536).operations().size());
                assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
            }
        }
    }
}
