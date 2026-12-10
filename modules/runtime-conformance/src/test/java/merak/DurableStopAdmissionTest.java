package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class DurableStopAdmissionTest {
    @ParameterizedTest
    @ValueSource(strings = {"legacy", "mixed", "no_stop_contract", "write"})
    void unsupportedMemberRejectsTheWholeBatchBeforeCancellingAnyOtherMember(String scenario)
            throws Exception {
        var cancelled = new AtomicInteger();
        var queries = new AtomicInteger();
        var unused = new AtomicInteger();
        var firstReady = new CompletableFuture<Void>();
        var badReady = new CompletableFuture<Void>();
        class SdkFactory implements StopRecoveryTaskFactory {
            final CompletableFuture<Void> ready;
            final boolean complete;

            SdkFactory(CompletableFuture<Void> ready, boolean complete) {
                this.ready = ready;
                this.complete = complete;
            }

            @Override
            public Task apply(Values configuration) {
                return new AsyncTask() {
                    @Override
                    public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
                        if (complete) return CompletableFuture.completedFuture(TaskOutcome.empty());
                        var sdk = new CompletableFuture<TaskOutcome>();
                        context.onCancellation(
                                () -> {
                                    cancelled.incrementAndGet();
                                    context.control().acknowledgeCancellation();
                                    sdk.complete(TaskOutcome.empty());
                                });
                        ready.complete(null);
                        return sdk;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {
                        if (complete) ready.complete(null);
                    }
                };
            }

            @Override
            public void validateStopRecovery(Values configuration, StopRecoveryRequest request) {}

            @Override
            public CompletionStage<StopRecoveryStatus> recoverStop(
                    Values configuration, StopRecoveryContext context) {
                queries.incrementAndGet();
                throw new AssertionError("Rejected admission queried an SDK");
            }
        }
        class ExecutionFactory extends SdkFactory implements ExecutionStopRecoveryTaskFactory {
            ExecutionFactory(CompletableFuture<Void> ready, boolean complete) {
                super(ready, complete);
            }
        }
        var first = new TaskReference("admission.first", "1");
        var bad = new TaskReference("admission.bad", "1");
        var tail = new TaskReference("admission.tail", "1");
        var effect =
                scenario.equals("write") || scenario.equals("no_stop_contract")
                        ? TaskDescriptor.Effect.WRITE
                        : TaskDescriptor.Effect.READ_ONLY;
        StopRecoveryTaskFactory badFactory =
                !scenario.equals("legacy")
                        ? new ExecutionFactory(badReady, scenario.equals("write"))
                        : new SdkFactory(badReady, false);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        first,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new ExecutionFactory(firstReady, false))
                        .registerVersion(
                                new TaskDescriptor(
                                        bad,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        effect == TaskDescriptor.Effect.WRITE
                                                        && !scenario.equals("no_stop_contract")
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                badFactory);
        var builder =
                ActorAgentGraph.builder()
                        .node("first", List.of(), tasks.bind(first, Values.empty()));
        if (scenario.equals("mixed")) {
            StopRecoveryTaskFactory legacy =
                    new SdkFactory(new CompletableFuture<>(), false) {
                        @Override
                        public Task apply(Values configuration) {
                            unused.incrementAndGet();
                            return super.apply(configuration);
                        }
                    };
            tasks.registerVersion(
                    new TaskDescriptor(
                            tail,
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.READ_ONLY,
                            TaskDescriptor.Recovery.RECONCILE,
                            merak.graph.TaskDescriptor.StopContract.NONE),
                    legacy);
            builder.node(
                    "bad",
                    List.of(),
                    tasks.bind(bad, Values.empty()),
                    tasks.bind(tail, Values.empty()));
        } else builder.node("bad", List.of(), tasks.bind(bad, Values.empty()));
        var rejected = new CompletableFuture<GraphEvolutionException>();
        var plannerRef = new TaskReference("admission.planner", "1");
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context ->
                                        CompletableFuture.allOf(firstReady, badReady)
                                                .thenCompose(
                                                        value ->
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                PrepareEvolutionRequest
                                                                                        .stopping(
                                                                                                0,
                                                                                                Set
                                                                                                        .of(
                                                                                                                "first",
                                                                                                                "bad"),
                                                                                                Duration
                                                                                                        .ofSeconds(
                                                                                                                10))))
                                                .handle(
                                                        (hold, failure) -> {
                                                            Throwable cause = failure;
                                                            while (cause
                                                                            instanceof
                                                                            CompletionException
                                                                    && cause.getCause() != null)
                                                                cause = cause.getCause();
                                                            if (cause
                                                                    instanceof
                                                                    GraphEvolutionException
                                                                                    expected)
                                                                rejected.complete(expected);
                                                            else
                                                                rejected.completeExceptionally(
                                                                        new AssertionError(
                                                                                "Unsupported batch was admitted or failed unexpectedly",
                                                                                cause));
                                                            return TaskOutcome.waiting(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    new WaitRequest(
                                                                            "admission.finish",
                                                                            Values.empty(),
                                                                            ConfigurationSchema
                                                                                    .anyObject(),
                                                                            Duration.ofSeconds(10),
                                                                            1024));
                                                        });
        tasks.registerVersion(
                new TaskDescriptor(
                        plannerRef,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                planner);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        builder.evolvingNode("planner", List.of(), policy, tasks.bind(plannerRef, Values.empty()));
        var graphs = new GraphRegistry();
        var graph = graphs.publish("admission", "1", "handlers.1", builder.build(), null).graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data);
                var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(3)
                                        .queueCapacity(32)
                                        .build()
                                        .toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(
                                    MerakJob.of("admission", graph)
                                            .withTimeout(Duration.ofSeconds(15)))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(
                    GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                    rejected.get(5, TimeUnit.SECONDS).reason());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (handle.waitSnapshots().values().stream()
                                .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING))
                            Thread.sleep(1);
                    });
            assertEquals(0, cancelled.get());
            assertEquals(0, queries.get());
            assertEquals(0, unused.get());
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().validationAttempts());
            assertEquals(0, handle.topologySnapshots().get("/").holds().size());
            var owner =
                    (Map<?, ?>)
                            store.load(handle.id())
                                    .orElseThrow()
                                    .checkpoint()
                                    .require("owner", Map.class);
            var resources = (Map<?, ?>) owner.get("resources");
            assertEquals(
                    0,
                    ((Number) ((Map<?, ?>) resources.get("evolution")).get("holdIssues"))
                            .intValue());
            assertFalse(handle.completion().toCompletableFuture().isDone());
            handle.cancel();
            handle.await();
        }
    }
}
