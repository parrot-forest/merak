package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class BranchExecutionTest {
    private static ActorAgentGraph diamond(
            String selection, boolean asynchronous, JoinPolicy join, AtomicInteger calls) {
        java.util.function.Supplier<Task> branch =
                () ->
                        asynchronous
                                ? (AsyncTask)
                                        context -> {
                                            assertEquals(
                                                    Set.of("left", "right"),
                                                    context.allowedBranches());
                                            return CompletableFuture.completedFuture(
                                                    TaskOutcome.routed(
                                                            Values.of("seed", 21),
                                                            Values.of("root", 1),
                                                            selection == null
                                                                    ? Set.of()
                                                                    : Set.of(selection)));
                                        }
                                : context -> {
                                    context.setOutput("seed", 21);
                                    context.setResult("root", 1);
                                    context.selectBranches(
                                            selection == null ? Set.of() : Set.of(selection));
                                };
        return ActorAgentGraph.builder()
                .controlledNode(
                        "root",
                        List.of(),
                        NodeControls.branch(Map.of("left", "left", "right", "right")),
                        branch)
                .node(
                        "left",
                        List.of("root"),
                        () ->
                                context -> {
                                    calls.incrementAndGet();
                                    context.setOutput("value", 42);
                                })
                .node(
                        "right",
                        List.of("root"),
                        () ->
                                context -> {
                                    calls.incrementAndGet();
                                    context.setOutput("value", 42);
                                })
                .controlledNode(
                        "join",
                        List.of("left", "right"),
                        NodeControls.join(join),
                        () ->
                                context -> {
                                    calls.incrementAndGet();
                                    assertEquals(1, context.inputs().size());
                                    assertEquals(
                                            1,
                                            context.inputOutcomes().values().stream()
                                                    .filter(
                                                            edge ->
                                                                    edge.state()
                                                                            == NodeState.SKIPPED)
                                                    .count());
                                    assertThrows(
                                            UnsupportedOperationException.class,
                                            () -> context.inputOutcomes().clear());
                                    context.setResult(
                                            "answer",
                                            context.inputs()
                                                    .values()
                                                    .iterator()
                                                    .next()
                                                    .require("value", Integer.class));
                                })
                .build();
    }

    @Test
    void syncAndAsyncBranchesChooseEitherPathAndAllTerminalJoinProducesTheSameResult()
            throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            for (boolean async : List.of(false, true))
                for (String side : List.of("left", "right")) {
                    var calls = new AtomicInteger();
                    var handle =
                            engine.submit(
                                    MerakJob.of(
                                            "diamond",
                                            diamond(side, async, JoinPolicy.ALL_TERMINAL, calls)));
                    assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                    assertEquals(2, calls.get());
                    String skipped = side.equals("left") ? "right" : "left";
                    assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get(skipped).state());
                    assertEquals(0, handle.nodeSnapshots().get(skipped).attemptsStarted());
                    assertEquals(NodeState.SUCCEEDED, handle.nodeSnapshots().get("join").state());
                    assertEquals(3, handle.identitySnapshot().orElseThrow().acceptedCompletions());
                    assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
                    assertEquals(0, engine.resourceStatistics().reservedNodeCells());
                }
        }
    }

    @Test
    void noSelectedPathsFinishSuccessfullyWithExplicitSkippedSnapshotsAndNoFactories()
            throws Exception {
        var calls = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "none", diamond(null, false, JoinPolicy.ALL_SUCCESS, calls)));
            assertEquals(MerakJobResult.Status.SUCCEEDED, handle.await().status());
            assertEquals(0, calls.get());
            assertEquals(Set.of("root"), handle.await().outputs().keySet());
            for (String id : List.of("left", "right", "join"))
                assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get(id).state());
            assertEquals(
                    3,
                    handle.events().events().stream()
                            .filter(
                                    event ->
                                            event.kind() == RunEvent.Kind.NODE_STATE
                                                    && event.state().equals("SKIPPED"))
                            .count());
        }
    }

    @Test
    void failureHandlingRequiresAnExplicitDeclarationEvenForAllTerminal() throws Exception {
        for (boolean declared : List.of(false, true)) {
            var failure = new IllegalArgumentException("body");
            var handlerCalls = new AtomicInteger();
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "source",
                                    List.of(),
                                    () ->
                                            context -> {
                                                context.setResult("bad", 999);
                                                throw failure;
                                            })
                            .controlledNode(
                                    "handler",
                                    List.of("source"),
                                    new NodeControls(
                                            Map.of(),
                                            JoinPolicy.ALL_TERMINAL,
                                            declared ? Set.of("source") : Set.of()),
                                    () ->
                                            context -> {
                                                handlerCalls.incrementAndGet();
                                                assertTrue(context.inputs().isEmpty());
                                                assertEquals(
                                                        NodeState.FAILED,
                                                        context.inputOutcomes()
                                                                .get("source")
                                                                .state());
                                                assertEquals(
                                                        IllegalArgumentException.class.getName(),
                                                        context.inputOutcomes()
                                                                .get("source")
                                                                .failureType()
                                                                .orElseThrow());
                                                context.setResult("answer", 42);
                                            })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var handle = engine.submit(MerakJob.of("handled", graph));
                var result = handle.await();
                if (declared) {
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
                    assertEquals(1, handlerCalls.get());
                } else {
                    assertSame(failure, result.cause());
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertEquals(0, handlerCalls.get());
                }
                assertTrue(result.result().get("bad").isEmpty());
            }
        }
    }

    @Test
    void anySuccessRunsBeforeTheOtherBranchButTheRunStillWaitsAndKeepsTheWinnerFrozen()
            throws Exception {
        var slow = new CompletableFuture<TaskOutcome>();
        var fast = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(2);
        var joined = new CountDownLatch(1);
        var winner = new AtomicReference<String>();
        var inputs = new AtomicReference<Map<String, InputOutcome>>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "slow",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    entered.countDown();
                                                    return slow;
                                                })
                        .node(
                                "fast",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    entered.countDown();
                                                    return fast;
                                                })
                        .controlledNode(
                                "join",
                                List.of("slow", "fast"),
                                NodeControls.join(JoinPolicy.ANY_SUCCESS),
                                () ->
                                        context -> {
                                            winner.set(context.joinWinner().orElseThrow());
                                            inputs.set(context.inputOutcomes());
                                            assertEquals(Set.of("fast"), context.inputs().keySet());
                                            context.setResult(
                                                    "answer",
                                                    context.input("fast")
                                                            .require("value", Integer.class));
                                            joined.countDown();
                                        })
                        .output(
                                "answer",
                                ValueBinding.required(ValueReference.result("join", "answer")))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            var handle = engine.submit(MerakJob.of("any", graph));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            fast.complete(
                    new TaskOutcome(
                            Values.of("value", 42),
                            Values.of("value", 42),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            assertTrue(joined.await(3, TimeUnit.SECONDS));
            assertThrows(
                    TimeoutException.class,
                    () ->
                            handle.completion()
                                    .toCompletableFuture()
                                    .get(100, TimeUnit.MILLISECONDS));
            assertEquals("fast", winner.get());
            assertEquals(NodeState.PENDING, inputs.get().get("slow").state());
            slow.complete(
                    new TaskOutcome(
                            Values.of("value", 999),
                            Values.of("value", 999),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(NodeState.PENDING, inputs.get().get("slow").state());
            assertEquals(3, handle.identitySnapshot().orElseThrow().acceptedCompletions());
        }
    }

    @Test
    void lateUnacceptedFailureStillFailsFastAfterAnAnySuccessJoinAlreadyRan() throws Exception {
        var slow = new CompletableFuture<TaskOutcome>();
        var joined = new CountDownLatch(1);
        var failure = new IllegalStateException("late body");
        var graph =
                ActorAgentGraph.builder()
                        .node("slow", List.of(), () -> (AsyncTask) context -> slow)
                        .node("fast", List.of(), () -> context -> context.setOutput("value", 42))
                        .controlledNode(
                                "join",
                                List.of("slow", "fast"),
                                NodeControls.join(JoinPolicy.ANY_SUCCESS),
                                () ->
                                        context -> {
                                            context.setResult("answer", 42);
                                            joined.countDown();
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("late_failure", graph));
            assertTrue(joined.await(3, TimeUnit.SECONDS));
            slow.completeExceptionally(failure);
            assertSame(failure, handle.await().cause());
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
        }
    }

    @Test
    void invalidBranchSelectionIsPermanentEvenWhenTheNodeAllowsFailureRetries() throws Exception {
        var calls = new AtomicInteger();
        var posts = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("condition", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new Task() {
                                            public void execute(MerakTaskContext context) {
                                                calls.incrementAndGet();
                                                context.selectBranches(Set.of("absent"));
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                3,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ZERO,
                                Set.of(RetryPolicy.FailureKind.FAILURE)),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "root",
                                List.of(),
                                NodeBindings.none(),
                                policy,
                                NodeControls.branch(Map.of("yes", "end")),
                                registry.bind(descriptor.reference(), Values.empty()))
                        .node(
                                "end",
                                List.of("root"),
                                () -> {
                                    throw new AssertionError("unselected factory");
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("invalid", graph));
            assertInstanceOf(InvalidBranchSelectionException.class, handle.await().cause());
            assertEquals(1, calls.get());
            assertEquals(1, posts.get());
            assertEquals(1, handle.nodeSnapshots().get("root").attemptsStarted());
        }
    }

    @Test
    void nestedUnselectedBranchClosesAllOfItsChildrenBeforeTheOuterJoin() throws Exception {
        for (boolean nested : List.of(false, true)) {
            var calls = new AtomicInteger();
            var graph =
                    ActorAgentGraph.builder()
                            .controlledNode(
                                    "outer",
                                    List.of(),
                                    NodeControls.branch(
                                            Map.of("nested", "inner", "direct", "direct")),
                                    () ->
                                            context ->
                                                    context.selectBranches(
                                                            Set.of(nested ? "nested" : "direct")))
                            .controlledNode(
                                    "inner",
                                    List.of("outer"),
                                    NodeControls.branch(Map.of("yes", "yes", "no", "no")),
                                    () -> context -> context.selectBranches(Set.of("yes")))
                            .node(
                                    "yes",
                                    List.of("inner"),
                                    () ->
                                            context -> {
                                                calls.incrementAndGet();
                                                context.setOutput("value", 42);
                                            })
                            .node(
                                    "no",
                                    List.of("inner"),
                                    () -> {
                                        throw new AssertionError(
                                                "Unselected nested task factory ran");
                                    })
                            .node(
                                    "direct",
                                    List.of("outer"),
                                    () ->
                                            context -> {
                                                calls.incrementAndGet();
                                                context.setOutput("value", 42);
                                            })
                            .controlledNode(
                                    "join",
                                    List.of("yes", "no", "direct"),
                                    NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                    () ->
                                            context -> {
                                                assertEquals(1, context.inputs().size());
                                                context.setResult(
                                                        "answer",
                                                        context.inputs()
                                                                .values()
                                                                .iterator()
                                                                .next()
                                                                .require("value", Integer.class));
                                            })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
                var handle = engine.submit(MerakJob.of("nested", graph));
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                assertEquals(1, calls.get());
                assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("no").state());
                assertEquals(
                        nested ? NodeState.SUCCEEDED : NodeState.SKIPPED,
                        handle.nodeSnapshots().get("inner").state());
            }
        }
    }

    @Test
    void skippedInputsHonorRequiredAndOptionalBindingsBeforeCreatingTheJoinTask() throws Exception {
        for (boolean required : List.of(false, true)) {
            var calls = new AtomicInteger();
            var binding =
                    NodeBindings.builder()
                            .input(
                                    "leftValue",
                                    new ValueBinding(
                                            ValueReference.output("left", "value"), required))
                            .build();
            var graph =
                    ActorAgentGraph.builder()
                            .controlledNode(
                                    "root",
                                    List.of(),
                                    NodeControls.branch(Map.of("left", "left", "right", "right")),
                                    () -> context -> context.selectBranches(Set.of("right")))
                            .node(
                                    "left",
                                    List.of("root"),
                                    () -> {
                                        throw new AssertionError("Skipped factory");
                                    })
                            .node(
                                    "right",
                                    List.of("root"),
                                    () -> context -> context.setOutput("value", 42))
                            .controlledNode(
                                    "join",
                                    List.of("left", "right"),
                                    binding,
                                    NodeExecutionPolicy.defaults(),
                                    NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                    () -> {
                                        calls.incrementAndGet();
                                        return context -> {
                                            assertTrue(
                                                    context.boundInputs()
                                                            .get("leftValue")
                                                            .isEmpty());
                                            context.setResult(
                                                    "answer",
                                                    context.input("right")
                                                            .require("value", Integer.class));
                                        };
                                    })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var handle = engine.submit(MerakJob.of("binding", graph));
                var result = handle.await();
                if (required) {
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertEquals(0, calls.get());
                } else {
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(1, calls.get());
                }
                assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("left").state());
            }
        }
    }

    @Test
    void cancellationMixedWithSuccessUsesTheJoinTruthTableAndKeepsExternalConfirmationSeparate()
            throws Exception {
        for (var policy : JoinPolicy.values()) {
            var cancelled = new CompletableFuture<TaskOutcome>();
            cancelled.cancel(true);
            var request = new AtomicReference<AsyncTaskContext>();
            var calls = new AtomicInteger();
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "cancelled",
                                    List.of(),
                                    () ->
                                            (AsyncTask)
                                                    context -> {
                                                        request.set(context);
                                                        return cancelled;
                                                    })
                            .node(
                                    "success",
                                    List.of(),
                                    () -> context -> context.setOutput("value", 42))
                            .controlledNode(
                                    "join",
                                    List.of("cancelled", "success"),
                                    new NodeControls(Map.of(), policy, Set.of("cancelled")),
                                    () ->
                                            context -> {
                                                calls.incrementAndGet();
                                                assertEquals(
                                                        Set.of("success"),
                                                        context.inputs().keySet());
                                                context.setResult(
                                                        "answer",
                                                        context.input("success")
                                                                .require("value", Integer.class));
                                            })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
                var handle = engine.submit(MerakJob.of("cancelled_input", graph));
                var result = handle.await();
                assertEquals(NodeState.CANCELLED, handle.nodeSnapshots().get("cancelled").state());
                if (policy == JoinPolicy.ALL_SUCCESS) {
                    assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                    assertEquals(0, calls.get());
                    assertEquals(0, handle.nodeSnapshots().get("join").attemptsStarted());
                } else {
                    assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(1, calls.get());
                }
                assertEquals(1, engine.asyncOperationStatistics().inFlight());
                assertTrue(request.get().acknowledgeCancellation());
                assertEquals(0, engine.asyncOperationStatistics().inFlight());
            }
        }
    }

    @Test
    void anySuccessWithOnlyHandledFailuresFailsWithoutStartingTheJoin() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "a",
                                List.of(),
                                () ->
                                        context -> {
                                            throw new IllegalArgumentException("a");
                                        })
                        .node(
                                "b",
                                List.of(),
                                () ->
                                        context -> {
                                            throw new IllegalArgumentException("b");
                                        })
                        .controlledNode(
                                "join",
                                List.of("a", "b"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ANY_SUCCESS, Set.of("a", "b")),
                                () -> {
                                    throw new AssertionError("No successful input");
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("all_failed", graph));
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("join").state());
            assertEquals(0, handle.nodeSnapshots().get("join").attemptsStarted());
        }
    }

    @Test
    void aLegacyAsyncStrategyMayOnlySelectItsDeclaredPorts() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "condition",
                                List.of(),
                                NodeControls.branch(Map.of("yes", "yes", "no", "no")),
                                () ->
                                        new AsyncStrategyTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                assertEquals(
                                                        Set.of("yes", "no"),
                                                        context.allowedBranches());
                                                return CompletableFuture.completedFuture(
                                                        TaskOutcome.routed(
                                                                Values.of("value", 42),
                                                                Values.empty(),
                                                                Set.of("yes")));
                                            }
                                        })
                        .node(
                                "yes",
                                List.of("condition"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        context.input("condition")
                                                                .require("value", Integer.class)))
                        .node(
                                "no",
                                List.of("condition"),
                                () -> {
                                    throw new AssertionError("Skipped legacy route");
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("legacy_route", graph));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("no").state());
        }
    }
}
