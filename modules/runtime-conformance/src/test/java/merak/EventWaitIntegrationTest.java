package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class EventWaitIntegrationTest {
    private static final ConfigurationSchema SCHEMA =
            ConfigurationSchema.of(
                    "{\"type\":\"object\",\"required\":[\"answer\"],\"properties\":{\"answer\":{\"type\":\"integer\"}},\"additionalProperties\":false}");

    private static WaitRequest request(Duration timeout) {
        return new WaitRequest("approval", Values.of("hash", "fixed"), SCHEMA, timeout, 1000);
    }

    private static ActorAgentGraph graph(
            boolean async, WaitRequest request, AtomicInteger continued) {
        java.util.function.Supplier<Task> start =
                async
                        ? () ->
                                (AsyncTask)
                                        context ->
                                                CompletableFuture.completedFuture(
                                                        TaskOutcome.waiting(
                                                                Values.empty(),
                                                                Values.empty(),
                                                                request))
                        : () -> context -> context.requestEventWait(request);
        return ActorAgentGraph.builder()
                .node("wait", List.of(), start)
                .node(
                        "next",
                        List.of("wait"),
                        () ->
                                context -> {
                                    continued.incrementAndGet();
                                    var event = WaitResult.from(context.input("wait"));
                                    context.setResult(
                                            "answer",
                                            event.payload().require("answer", Integer.class));
                                })
                .build();
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static EventReceipt receipt(JobHandle handle, WaitEvent event) throws Exception {
        return handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0
                                && engine.resourceStatistics().activeEventWaits() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.asyncOperationStatistics().inFlight() == 0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void eventWaitReleasesOnlyWorkerAndActorPermitAndResumesOriginalAttempt(boolean async)
            throws Exception {
        var continued = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "event_wait",
                                    graph(async, request(Duration.ofSeconds(10)), continued)));
            var wait = waiting(handle);
            eventually(
                    () ->
                            engine.runningTaskCount() == 0
                                    && engine.resourceStatistics().reservedNodeCells() == 0);
            eventually(() -> handle.snapshot().orElseThrow().state() == RunState.WAITING);
            assertEquals(1, engine.resourceStatistics().activeEventWaits());
            assertEquals(NodeState.WAITING_EVENT, handle.nodeSnapshots().get("wait").state());
            var other =
                    engine.submit(
                                    MerakJob.of(
                                            "other",
                                            ActorAgentGraph.builder()
                                                    .node(
                                                            "n",
                                                            List.of(),
                                                            () ->
                                                                    context ->
                                                                            context.setResult(
                                                                                    "ok", true))
                                                    .build()))
                            .await();
            assertTrue(other.isSucceed());
            var event = wait.event(UUID.randomUUID(), Values.of("answer", 42));
            assertEquals(EventReceipt.Status.ACCEPTED, receipt(handle, event).status());
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, continued.get());
            assertEquals(1, handle.nodeSnapshots().get("wait").attemptsStarted());
            assertEquals(
                    WaitSnapshot.Phase.RESUMED, handle.waitSnapshots().get(wait.waitId()).phase());
            assertEquals(EventReceipt.Status.DUPLICATE, receipt(handle, event).status());
            assertEquals(
                    EventReceipt.Status.TERMINAL,
                    receipt(handle, wait.event(UUID.randomUUID(), Values.of("answer", 99)))
                            .status());
            assertThrows(UnsupportedOperationException.class, () -> handle.waitSnapshots().clear());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"run", "wait", "key", "expiry", "owner", "path", "iteration", "attempt"})
    void forgedOrStaleIdentitiesCannotWakeAnAttempt(String field) throws Exception {
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "identity",
                                    graph(
                                            false,
                                            request(Duration.ofSeconds(10)),
                                            new AtomicInteger())));
            var wait = waiting(handle);
            var original = wait.attempt();
            var node = original.node();
            if (field.equals("run") || field.equals("path") || field.equals("iteration"))
                node =
                        new NodeIdentity(
                                field.equals("run") ? UUID.randomUUID() : node.runId(),
                                field.equals("path") ? "/other/" : node.path(),
                                node.nodeId(),
                                field.equals("iteration") ? node.iteration() + 1 : node.iteration(),
                                0);
            var attempt =
                    new AttemptIdentity(
                            node,
                            field.equals("attempt") ? original.number() + 1 : original.number(),
                            original.id(),
                            field.equals("owner")
                                    ? original.ownerEpoch() + 1
                                    : original.ownerEpoch(),
                            original.createdRevision());
            var event =
                    new WaitEvent(
                            UUID.randomUUID(),
                            field.equals("wait") ? UUID.randomUUID() : wait.waitId(),
                            attempt,
                            field.equals("key") ? "other" : wait.request().key(),
                            field.equals("expiry")
                                    ? wait.expiresAt().plusSeconds(1)
                                    : wait.expiresAt(),
                            Values.of("answer", 1));
            assertEquals(
                    field.equals("wait")
                            ? EventReceipt.Status.UNKNOWN_WAIT
                            : EventReceipt.Status.WRONG_IDENTITY,
                    receipt(handle, event).status());
            assertEquals(NodeState.WAITING_EVENT, handle.nodeSnapshots().get("wait").state());
            assertEquals(1, engine.resourceStatistics().activeEventWaits());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            released(engine);
        }
    }

    @Test
    void schemaAndPayloadBytesAreCheckedBeforeOwnerAndDoNotConsumeWait() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "validation",
                                    graph(
                                            false,
                                            request(Duration.ofSeconds(10)),
                                            new AtomicInteger())));
            var wait = waiting(handle);
            assertEquals(
                    EventReceipt.Status.INVALID_PAYLOAD,
                    receipt(handle, wait.event(UUID.randomUUID(), Values.of("answer", "wrong")))
                            .status());
            assertEquals(
                    EventReceipt.Status.INVALID_PAYLOAD,
                    receipt(
                                    handle,
                                    wait.event(
                                            UUID.randomUUID(), Values.of("text", "x".repeat(1001))))
                            .status());
            assertEquals(NodeState.WAITING_EVENT, handle.nodeSnapshots().get("wait").state());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    receipt(handle, wait.event(UUID.randomUUID(), Values.of("answer", 42)))
                            .status());
            assertTrue(handle.await().isSucceed());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wait", "job", "attempt", "cancel", "close"})
    void allTerminationPathsCloseWaitsAndRejectLateEvents(String mode) throws Exception {
        var continued = new AtomicInteger();
        var waitRequest = request(Duration.ofMillis(mode.equals("wait") ? 250 : 10000));
        var builder = ActorAgentGraph.builder();
        if (mode.equals("attempt"))
            builder.policyNode(
                    "wait",
                    List.of(),
                    new NodeExecutionPolicy(
                            Duration.ofMillis(250), Duration.ZERO, RetryPolicy.none(), null),
                    () -> context -> context.requestEventWait(waitRequest));
        else
            builder.node("wait", List.of(), () -> context -> context.requestEventWait(waitRequest));
        builder.node("next", List.of("wait"), () -> context -> continued.incrementAndGet());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("terminate", builder.build())
                                    .withTimeout(
                                            Duration.ofMillis(mode.equals("job") ? 500 : 10000)));
            var wait = waiting(handle);
            if (mode.equals("cancel")) handle.cancel();
            if (mode.equals("close")) engine.close();
            var result = handle.await();
            assertFalse(result.isSucceed());
            assertEquals(0, continued.get());
            if (mode.equals("wait")) {
                assertInstanceOf(EventWaitTimeoutException.class, result.cause());
                assertEquals(NodeState.TIMED_OUT, handle.nodeSnapshots().get("wait").state());
            }
            var snapshot = handle.waitSnapshots().get(wait.waitId());
            assertNotEquals(WaitSnapshot.Phase.WAITING, snapshot.phase());
            assertNotEquals(
                    EventReceipt.Status.ACCEPTED,
                    receipt(handle, wait.event(UUID.randomUUID(), Values.of("answer", 42)))
                            .status());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            released(engine);
        }
    }

    @Test
    void concurrentRepeatedEventsExecuteSuccessorOnce() throws Exception {
        var pool = Executors.newFixedThreadPool(8);
        var continued = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "duplicate",
                                    graph(true, request(Duration.ofSeconds(10)), continued)));
            var wait = waiting(handle);
            var event = wait.event(UUID.randomUUID(), Values.of("answer", 42));
            var barrier = new CountDownLatch(1);
            var futures = new ArrayList<Future<EventReceipt>>();
            for (int i = 0; i < 32; i++)
                futures.add(
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return receipt(handle, event);
                                }));
            barrier.countDown();
            int accepted = 0;
            for (var future : futures) {
                var receipt = future.get(10, TimeUnit.SECONDS);
                assertTrue(
                        Set.of(
                                        EventReceipt.Status.ACCEPTED,
                                        EventReceipt.Status.DUPLICATE,
                                        EventReceipt.Status.TERMINAL)
                                .contains(receipt.status()));
                if (receipt.status() == EventReceipt.Status.ACCEPTED) accepted++;
            }
            assertEquals(1, accepted);
            assertTrue(handle.await().isSucceed());
            assertEquals(1, continued.get());
            released(engine);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void globalWaitLimitRejectsNewRunAndCapacityReturnsAfterResume() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxEventWaits(1)
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var first =
                    engine.submit(
                            MerakJob.of(
                                    "first",
                                    graph(
                                            false,
                                            request(Duration.ofSeconds(10)),
                                            new AtomicInteger())));
            var wait = waiting(first);
            var rejected =
                    engine.submit(
                                    MerakJob.of(
                                            "rejected",
                                            graph(
                                                    false,
                                                    request(Duration.ofSeconds(10)),
                                                    new AtomicInteger())))
                            .await();
            assertInstanceOf(RejectedExecutionException.class, rejected.cause());
            assertEquals(1, engine.resourceStatistics().activeEventWaits());
            assertEquals(1, engine.resourceStatistics().eventWaitAdmissionRejections());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    receipt(first, wait.event(UUID.randomUUID(), Values.of("answer", 1))).status());
            assertTrue(first.await().isSucceed());
            var third =
                    engine.submit(
                            MerakJob.of(
                                    "third",
                                    graph(
                                            false,
                                            request(Duration.ofSeconds(10)),
                                            new AtomicInteger())));
            waiting(third);
            third.cancel();
            third.await();
            released(engine);
        }
    }

    @Test
    void perRunWaitLimitAppliesAcrossParallelRootNodes() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "a",
                                List.of(),
                                () ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(10))))
                        .node(
                                "b",
                                List.of(),
                                () ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(10))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxEventWaitsPerRun(1)
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("per_run", graph));
            var result = handle.await();
            assertInstanceOf(RejectedExecutionException.class, result.cause());
            assertTrue(
                    handle.waitSnapshots().values().stream()
                            .allMatch(wait -> wait.phase() != WaitSnapshot.Phase.WAITING));
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"pipeline", "reserved", "duplicate", "mixed", "engine-bytes"})
    void invalidWaitControlNeverPublishesAnActiveWait(String mode) throws Exception {
        var waitRequest = request(Duration.ofSeconds(10));
        java.util.function.Supplier<Task> task =
                () ->
                        context -> {
                            context.requestEventWait(waitRequest);
                            if (mode.equals("reserved"))
                                context.setOutput(WaitResult.OUTPUT_KEY, "reserved");
                            if (mode.equals("duplicate")) context.requestEventWait(waitRequest);
                            if (mode.equals("mixed"))
                                context.requestLoop(
                                        new LoopRequest(
                                                "undeclared",
                                                Values.empty(),
                                                java.util.Optional.empty()));
                        };
        var builder = ActorAgentGraph.builder();
        if (mode.equals("pipeline"))
            builder.node(
                    "wait",
                    List.of(),
                    task,
                    () -> context -> fail("Pipeline continued after wait"));
        else builder.node("wait", List.of(), task);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxEventBytes(mode.equals("engine-bytes") ? 100 : 65536)
                                .build())) {
            var handle = engine.submit(MerakJob.of("invalid", builder.build()));
            var result = handle.await();
            assertFalse(result.isSucceed());
            assertTrue(handle.waitSnapshots().isEmpty());
            released(engine);
        }
    }

    @Test
    void waitInsideLoopKeepsIterationIdentityAndBoundsTerminalHistory() throws Exception {
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                () ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(10))))
                        .node(
                                "step",
                                List.of("wait"),
                                () ->
                                        context -> {
                                            int n =
                                                    context.parameters().require("n", Integer.class)
                                                            + 1;
                                            assertEquals(
                                                    n,
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .node()
                                                            .iteration());
                                            var step =
                                                    n == 5
                                                            ? LoopStep.finish(
                                                                    Values.of("n", n),
                                                                    Values.of("answer", 42))
                                                            : LoopStep.next(Values.of("n", n));
                                            step.toValues().asMap().forEach(context::setResult);
                                        })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("n", 0),
                                                                java.util.Optional.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .eventHistoryCapacity(2)
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("loop_wait", graph));
            WaitEvent old = null;
            for (int i = 1; i <= 5; i++) {
                var wait = waiting(handle);
                assertEquals(i, wait.attempt().node().iteration());
                eventually(() -> handle.snapshot().orElseThrow().state() == RunState.WAITING);
                var event = wait.event(UUID.randomUUID(), Values.of("answer", i));
                if (old != null)
                    assertNotEquals(EventReceipt.Status.ACCEPTED, receipt(handle, old).status());
                assertEquals(EventReceipt.Status.ACCEPTED, receipt(handle, event).status());
                old = event;
            }
            assertTrue(handle.await().isSucceed());
            assertEquals(2, handle.waitSnapshots().size());
            released(engine);
        }
    }

    @Test
    void fanOutWaitsHaveIndependentIdentityAndParentCancellationClosesAllChildren()
            throws Exception {
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                () ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(10))))
                        .node(
                                "next",
                                List.of("wait"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        WaitResult.from(context.input("wait"))
                                                                .payload()
                                                                .require("answer", Integer.class)))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "children",
                                        leaf,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "a",
                                                                                Values.empty()),
                                                                        new FanOutItem(
                                                                                "b",
                                                                                Values.empty())))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("child_wait", graph));
            eventually(() -> handle.waitSnapshots().size() == 2);
            var waits = List.copyOf(handle.waitSnapshots().values());
            assertNotEquals(
                    waits.get(0).attempt().node().path(), waits.get(1).attempt().node().path());
            assertEquals(2, engine.resourceStatistics().activeEventWaits());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    receipt(handle, waits.get(1).event(UUID.randomUUID(), Values.of("answer", 2)))
                            .status());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    receipt(handle, waits.get(0).event(UUID.randomUUID(), Values.of("answer", 1)))
                            .status());
            assertTrue(handle.await().isSucceed());
            released(engine);
            var cancelled = engine.submit(MerakJob.of("cancel_children", graph));
            eventually(() -> cancelled.waitSnapshots().size() == 2);
            var before = cancelled.waitSnapshots();
            assertTrue(cancelled.cancel());
            cancelled.await();
            assertTrue(
                    cancelled.waitSnapshots().values().stream()
                            .allMatch(wait -> wait.phase() == WaitSnapshot.Phase.CANCELLED));
            for (var wait : before.values())
                assertNotEquals(
                        EventReceipt.Status.ACCEPTED,
                        receipt(cancelled, wait.event(UUID.randomUUID(), Values.of("answer", 99)))
                                .status());
            released(engine);
        }
    }

    @Test
    void cancellationAndEventRacesNeverPublishTwoResultsOrLeakQuotas() throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            for (int i = 0; i < 40; i++) {
                var continued = new AtomicInteger();
                var handle =
                        engine.submit(
                                MerakJob.of(
                                        "race",
                                        graph(
                                                i % 2 == 0,
                                                request(Duration.ofSeconds(10)),
                                                continued)));
                var wait = waiting(handle);
                var barrier = new CountDownLatch(1);
                var sent =
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return receipt(
                                            handle,
                                            wait.event(UUID.randomUUID(), Values.of("answer", 42)));
                                });
                var cancel =
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return handle.cancel();
                                });
                barrier.countDown();
                sent.get(5, TimeUnit.SECONDS);
                cancel.get(5, TimeUnit.SECONDS);
                var result = handle.await();
                assertTrue(
                        Set.of(MerakJobResult.Status.SUCCEEDED, MerakJobResult.Status.CANCELLED)
                                .contains(result.status()));
                assertTrue(continued.get() <= 1);
                if (result.isSucceed()) assertEquals(1, continued.get());
                var nodes = handle.nodeSnapshots();
                var waits = handle.waitSnapshots();
                assertSame(result, handle.await());
                assertEquals(nodes, handle.nodeSnapshots());
                assertEquals(waits, handle.waitSnapshots());
                released(engine);
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void eventSubmissionUsesBoundedPublicationCapacityBeforeEnteringActorMailbox()
            throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .completionQueueCapacity(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "bounded_events",
                                    graph(
                                            false,
                                            request(Duration.ofSeconds(10)),
                                            new AtomicInteger())));
            var wait = waiting(handle);
            assertThrows(
                    RejectedExecutionException.class,
                    () -> handle.signal(wait.event(UUID.randomUUID(), Values.of("answer", 42))));
            assertEquals(NodeState.WAITING_EVENT, handle.nodeSnapshots().get("wait").state());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            released(engine);
        }
    }

    @Test
    void runBecomesWaitingOnlyWhenOtherAsynchronousWorkHasFinished() throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var started = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                () ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(10))))
                        .node(
                                "async",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    started.countDown();
                                                    return pending;
                                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("mixed_wait", graph));
            var wait = waiting(handle);
            assertTrue(started.await(5, TimeUnit.SECONDS));
            eventually(() -> handle.nodeSnapshots().get("async").state() == NodeState.ASYNC_WAIT);
            assertEquals(RunState.RUNNING, handle.snapshot().orElseThrow().state());
            pending.complete(TaskOutcome.empty());
            eventually(() -> handle.snapshot().orElseThrow().state() == RunState.WAITING);
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    receipt(handle, wait.event(UUID.randomUUID(), Values.of("answer", 42)))
                            .status());
            assertTrue(handle.await().isSucceed());
            assertEquals(RunState.SUCCEEDED, handle.snapshot().orElseThrow().state());
            released(engine);
        }
    }
}
