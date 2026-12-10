package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class BranchRetryBudgetTest {
    enum FailurePhase {
        BODY,
        POST
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static NodeExecutionPolicy retry(Duration timeout, RetryPolicy.FailureKind kind) {
        return new NodeExecutionPolicy(
                timeout,
                Duration.ZERO,
                new RetryPolicy(
                        2, Duration.ZERO, Duration.ZERO, 1, 0, Duration.ofSeconds(5), Set.of(kind)),
                null);
    }

    private static TaskDescriptor pure() {
        return new TaskDescriptor(
                new TaskReference("route", "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    @Test
    void reconciliationRetryRequiresExplicitResumptionAndASingleTaskPipeline() {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("reconcile", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var constructed = new AtomicInteger();
        var ordinary =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored -> {
                                    constructed.incrementAndGet();
                                    return context -> {};
                                })
                        .bind(descriptor.reference(), Values.empty());
        ResumableTaskFactory factory =
                ignored -> {
                    constructed.incrementAndGet();
                    return context -> {};
                };
        var resumable =
                new TaskRegistry()
                        .registerVersion(descriptor, factory)
                        .bind(descriptor.reference(), Values.empty());
        var policy = retry(Duration.ZERO, RetryPolicy.FailureKind.TRANSIENT);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .policyNode("call", List.of(), policy, ordinary)
                                .build());
        assertDoesNotThrow(
                () ->
                        ActorAgentGraph.builder()
                                .policyNode("call", List.of(), policy, resumable)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .policyNode("call", List.of(), policy, resumable, resumable)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskDescriptor(
                                new TaskReference("unknown", "1"),
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.UNKNOWN,
                                TaskDescriptor.Recovery.RECONCILE,
                                merak.graph.TaskDescriptor.StopContract.NONE));
        assertEquals(0, constructed.get());
    }

    private static ActorAgentGraph diamond(
            TaskBinding binding, NodeExecutionPolicy policy, AtomicInteger right) {
        return ActorAgentGraph.builder()
                .controlledNode(
                        "route",
                        List.of(),
                        NodeBindings.none(),
                        policy,
                        NodeControls.branch(Map.of("left", "left", "right", "right")),
                        binding)
                .node(
                        "left",
                        List.of("route"),
                        () -> {
                            throw new AssertionError("Failed attempt selection escaped");
                        })
                .node(
                        "right",
                        List.of("route"),
                        () ->
                                context -> {
                                    right.incrementAndGet();
                                    context.setOutput(
                                            "value",
                                            context.input("route").require("value", Integer.class));
                                })
                .controlledNode(
                        "join",
                        List.of("left", "right"),
                        NodeControls.join(JoinPolicy.ALL_TERMINAL),
                        () ->
                                context -> {
                                    assertEquals(
                                            NodeState.SKIPPED,
                                            context.inputOutcomes().get("left").state());
                                    assertTrue(context.inheritedResult().get("bad").isEmpty());
                                    context.setResult(
                                            "answer",
                                            context.input("right").require("value", Integer.class));
                                })
                .build();
    }

    @ParameterizedTest
    @EnumSource(FailurePhase.class)
    void failedBodyOrPostSelectionDoesNotEscapeAndRetryMaySelectAnotherPath(FailurePhase phase)
            throws Exception {
        var factories = new AtomicInteger();
        var posts = new AtomicInteger();
        var right = new AtomicInteger();
        var failure = new IllegalStateException("first attempt");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                pure(),
                                config -> {
                                    int number = factories.incrementAndGet();
                                    return new Task() {
                                        @Override
                                        public void execute(MerakTaskContext context) {
                                            context.selectBranches(
                                                    Set.of(number == 1 ? "left" : "right"));
                                            if (number == 1) {
                                                context.setResult("bad", 999);
                                                if (phase == FailurePhase.BODY) throw failure;
                                            }
                                            context.setOutput("value", 42);
                                        }

                                        @Override
                                        public void postExecute(MerakTaskContext context) {
                                            posts.incrementAndGet();
                                            if (number == 1 && phase == FailurePhase.POST)
                                                throw failure;
                                        }
                                    };
                                });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "reroute",
                                    diamond(
                                            registry.bind(pure().reference(), Values.empty()),
                                            retry(Duration.ZERO, RetryPolicy.FailureKind.FAILURE),
                                            right)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertTrue(result.result().get("bad").isEmpty());
            assertEquals(2, factories.get());
            assertEquals(2, posts.get());
            assertEquals(1, right.get());
            assertEquals(2, handle.nodeSnapshots().get("route").attemptsStarted());
            assertEquals(0, handle.nodeSnapshots().get("left").attemptsStarted());
            assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("left").state());
            assertEquals(
                    1,
                    handle.events().events().stream()
                            .filter(
                                    event ->
                                            event.kind() == RunEvent.Kind.NODE_STATE
                                                    && event.node()
                                                            .map(NodeIdentity::nodeId)
                                                            .orElse("")
                                                            .equals("left")
                                                    && event.state().equals("SKIPPED"))
                            .count());
        }
    }

    @Test
    void timedOutAsyncAttemptCannotReplaceSuccessfulRetryBranchOrPublishItsPrivateValues()
            throws Exception {
        var first = new CompletableFuture<TaskOutcome>();
        var factories = new AtomicInteger();
        var posts = new AtomicInteger();
        var right = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                pure(),
                                config -> {
                                    int number = factories.incrementAndGet();
                                    return new AsyncTask() {
                                        @Override
                                        public boolean preExecute(MerakTaskContext context) {
                                            if (number == 1) {
                                                context.selectBranches(Set.of("left"));
                                                context.setResult("bad", 999);
                                            }
                                            return true;
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executeAsync(
                                                AsyncTaskContext context) {
                                            return number == 1
                                                    ? first
                                                    : CompletableFuture.completedFuture(
                                                            TaskOutcome.routed(
                                                                    Values.of("value", 42),
                                                                    Values.empty(),
                                                                    Set.of("right")));
                                        }

                                        @Override
                                        public void postExecute(MerakTaskContext context) {
                                            posts.incrementAndGet();
                                        }
                                    };
                                });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "late_route",
                                    diamond(
                                            registry.bind(pure().reference(), Values.empty()),
                                            retry(
                                                    Duration.ofMillis(300),
                                                    RetryPolicy.FailureKind.TIMEOUT),
                                            right)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            eventually(() -> posts.get() == 2);
            assertEquals(2, factories.get());
            assertEquals(1, right.get());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            var nodes = handle.nodeSnapshots();
            var events = handle.events();
            var identity = handle.identitySnapshot();
            first.complete(
                    TaskOutcome.routed(
                            Values.of("value", 999), Values.of("bad", 999), Set.of("left")));
            eventually(() -> engine.asyncOperationStatistics().inFlight() == 0);
            assertSame(result, handle.await());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(events, handle.events());
            assertEquals(identity, handle.identitySnapshot());
            assertTrue(result.result().get("bad").isEmpty());
            assertEquals(0, handle.nodeSnapshots().get("left").attemptsStarted());
        }
    }

    @Test
    void runDeadlineStillTerminatesAfterAnyJoinSucceededAndCannotBeHandledAsAnInputFailure()
            throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var joined = new CountDownLatch(1);
        var cancels = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "pending",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            cancels::incrementAndGet);
                                                    entered.countDown();
                                                    return pending;
                                                })
                        .node("fast", List.of(), () -> context -> context.setOutput("value", 42))
                        .controlledNode(
                                "join",
                                List.of("pending", "fast"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ANY_SUCCESS, Set.of("pending")),
                                () ->
                                        context -> {
                                            context.setResult("answer", 42);
                                            joined.countDown();
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("deadline", graph).withTimeout(Duration.ofSeconds(1)));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(joined.await(3, TimeUnit.SECONDS));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertEquals(NodeState.TIMED_OUT, handle.nodeSnapshots().get("pending").state());
            assertEquals(NodeState.SUCCEEDED, handle.nodeSnapshots().get("join").state());
            var nodes = handle.nodeSnapshots();
            var events = handle.events();
            pending.complete(
                    new TaskOutcome(
                            Values.of("value", 999),
                            Values.of("bad", 999),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            eventually(
                    () ->
                            engine.asyncOperationStatistics().inFlight() == 0
                                    && engine.asyncStatistics().liveOperations() == 0
                                    && cancels.get() == 1);
            assertSame(result, handle.await());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(events, handle.events());
        }
    }

    @Test
    void failedHandlerMayBeExplicitlyHandledAgainWithoutPublishingEitherFailedContribution()
            throws Exception {
        var sourceFailure = new IllegalArgumentException("source");
        var handlerFailure = new IllegalStateException("handler");
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "source",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setResult("bad", 999);
                                            throw sourceFailure;
                                        })
                        .controlledNode(
                                "handler",
                                List.of("source"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("source")),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    IllegalArgumentException.class.getName(),
                                                    context.inputOutcomes()
                                                            .get("source")
                                                            .failureType()
                                                            .orElseThrow());
                                            assertTrue(
                                                    context.inheritedResult().get("bad").isEmpty());
                                            context.setResult("bad", 888);
                                            throw handlerFailure;
                                        })
                        .controlledNode(
                                "rescue",
                                List.of("handler"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("handler")),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    IllegalStateException.class.getName(),
                                                    context.inputOutcomes()
                                                            .get("handler")
                                                            .failureType()
                                                            .orElseThrow());
                                            assertTrue(context.inputs().isEmpty());
                                            assertTrue(
                                                    context.inheritedResult().get("bad").isEmpty());
                                            context.setResult("answer", 42);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("chain", graph));
            var result = handle.await();
            assertTrue(result.isSucceed());
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertTrue(result.result().get("bad").isEmpty());
            assertEquals(Set.of("rescue"), result.outputs().keySet());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("source").state());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("handler").state());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void everyOutgoingEdgeMustDeclareHandlingBeforeEitherHandlerCanExecute(boolean allHandled)
            throws Exception {
        var calls = new AtomicInteger();
        var failure = new IllegalStateException("source");
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "source",
                                List.of(),
                                () ->
                                        context -> {
                                            throw failure;
                                        })
                        .controlledNode(
                                "a",
                                List.of("source"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("source")),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("a", 21);
                                        })
                        .controlledNode(
                                "b",
                                List.of("source"),
                                new NodeControls(
                                        Map.of(),
                                        JoinPolicy.ALL_TERMINAL,
                                        allHandled ? Set.of("source") : Set.of()),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("b", 21);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("two_handlers", graph));
            var result = handle.await();
            if (allHandled) {
                assertTrue(result.isSucceed());
                assertEquals(2, calls.get());
                assertEquals(21, result.result().get("a", Integer.class).get());
                assertEquals(21, result.result().get("b", Integer.class).get());
            } else {
                assertSame(failure, result.cause());
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertEquals(0, calls.get());
            }
        }
    }

    @Test
    void joinFailureWithoutAnAttemptCanFlowToAnExplicitHandler() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "source",
                                List.of(),
                                () ->
                                        context -> {
                                            throw new IllegalStateException("source");
                                        })
                        .controlledNode(
                                "join",
                                List.of("source"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_SUCCESS, Set.of("source")),
                                () -> {
                                    throw new AssertionError("Failed join must not create a task");
                                })
                        .controlledNode(
                                "rescue",
                                List.of("join"),
                                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("join")),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    NodeState.FAILED,
                                                    context.inputOutcomes().get("join").state());
                                            assertTrue(context.inputs().isEmpty());
                                            context.setResult("answer", 42);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("join_failure", graph));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("join").state());
            assertEquals(0, handle.nodeSnapshots().get("join").attemptsStarted());
        }
    }
}
