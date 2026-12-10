package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionAuthorizationTest {
    private static final TaskReference TASK = new TaskReference("generated", "1"),
            AUTH = new TaskReference("host.authorize", "1");

    private static Values node(int depth, GraphEvolutionMode mode) {
        return Values.copyOf(
                Map.of(
                        "id",
                        "generated",
                        "inheritEvolution",
                        true,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        TASK.type(),
                                        "version",
                                        TASK.version(),
                                        "config",
                                        Map.of("depth", depth, "mode", mode.name())))));
    }

    private static GraphEvolutionRequest proposal(int depth, GraphEvolutionMode mode) {
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var id = "node." + depth;
            var raw = new LinkedHashMap<>(node(depth, mode).asMap());
            raw.put("id", id);
            raw.put("dependsOn", List.of(depth == 2 ? "planner" : "node." + (depth + 1)));
            return GraphEvolutionRequest.patch(
                    "op." + depth,
                    2 - depth,
                    GraphPatch.builder().addNode(Values.copyOf(raw)).build());
        }
        return new GraphEvolutionRequest(
                "op." + depth,
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(node(depth, mode).asMap())))),
                Values.of("private", "sensitive-marker"),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static GraphEvolutionAuthorization authorization(
            boolean approval, Duration timeout, GraphEvolutionAuthorization.Authorizer authorizer) {
        return new GraphEvolutionAuthorization(
                AUTH,
                timeout,
                approval
                        ? Optional.of(
                                new GraphEvolutionAuthorization.Approval(
                                        Duration.ofSeconds(10), 65536))
                        : Optional.empty(),
                authorizer);
    }

    private static TaskRegistry tasks(AtomicInteger factories) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                TASK,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        config -> {
                            factories.incrementAndGet();
                            return context -> {
                                int depth = config.require("depth", Integer.class);
                                var mode =
                                        GraphEvolutionMode.valueOf(
                                                config.require("mode", String.class));
                                if (depth > 0)
                                    context.requestGraphEvolution(proposal(depth - 1, mode));
                                else context.setResult("answer", 42);
                            };
                        });
    }

    private static GraphEvolutionPolicy policy(
            TaskRegistry tasks,
            GraphEvolutionMode mode,
            GraphEvolutionAuthorization authorization) {
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(TASK)
                .modes(Set.of(mode))
                .allowNestedEvolution(true)
                .authorization(authorization)
                .build();
    }

    private static void until(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(6),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        until(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(value -> value.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static void signal(JobHandle handle, WaitSnapshot wait, boolean approved, String hash)
            throws Exception {
        assertEquals(
                EventReceipt.Status.ACCEPTED,
                handle.signal(
                                wait.event(
                                        UUID.randomUUID(),
                                        Values.copyOf(
                                                Map.of("approved", approved, "contentHash", hash))))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());
    }

    private static void released(MerakEngine engine) {
        until(
                () ->
                        engine.activeJobCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().activeEventWaits() == 0);
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void everyNewPlanInAllFourModesRequiresItsOwnBoundApprovalOnTheOriginalOwner(
            GraphEvolutionMode mode) throws Exception {
        var factories = new AtomicInteger();
        var requests = new CopyOnWriteArrayList<GraphEvolutionAuthorization.Request>();
        var policy =
                policy(
                        tasks(factories),
                        mode,
                        authorization(
                                true,
                                Duration.ofSeconds(5),
                                request -> {
                                    assertTrue(
                                            Thread.currentThread()
                                                    .getName()
                                                    .startsWith(
                                                            merak.RuntimeTestConfiguration
                                                                    .workerPrefix()));
                                    requests.add(request);
                                    return true;
                                }));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(proposal(2, mode)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("nested.approval", graph));
            var hashes = new HashSet<String>();
            var attempts = new HashSet<AttemptIdentity>();
            for (int i = 0; i < 3; i++) {
                var wait = waiting(handle);
                assertEquals(i, factories.get());
                assertTrue(attempts.add(wait.attempt()));
                assertTrue(
                        hashes.add(wait.request().metadata().require("contentHash", String.class)));
                assertEquals(handle.id(), wait.attempt().node().runId());
                assertEquals(
                        "graphEvolutionApproval",
                        wait.request().metadata().require("kind", String.class));
                assertFalse(wait.request().metadata().toString().contains("sensitive-marker"));
                until(
                        () ->
                                engine.runningTaskCount() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
                signal(
                        handle,
                        wait,
                        true,
                        wait.request().metadata().require("contentHash", String.class));
            }
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(3, factories.get());
            assertEquals(9, requests.size());
            assertEquals(
                    3,
                    requests.stream()
                            .filter(
                                    request ->
                                            request.stage()
                                                    == GraphEvolutionAuthorization.Stage
                                                            .BEFORE_APPLY)
                            .count());
            assertEquals(
                    3,
                    handle.waitSnapshots().values().stream()
                            .filter(value -> value.phase() == WaitSnapshot.Phase.RESUMED)
                            .count());
            released(engine);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionAuthorization.Stage.class,
            names = {"BEFORE_COMPILE", "AFTER_APPROVAL", "BEFORE_APPLY"})
    void eachNestedAuthorizationBoundaryCanRevokeBeforeTheNewFactoryIsInvoked(
            GraphEvolutionAuthorization.Stage stage) throws Exception {
        var factories = new AtomicInteger();
        var policy =
                policy(
                        tasks(factories),
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization(
                                true,
                                Duration.ofSeconds(5),
                                request ->
                                        !(request.proposal().operationId().equals("op.1")
                                                && request.stage() == stage)));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        proposal(
                                                                2,
                                                                GraphEvolutionMode
                                                                        .EXECUTE_SUBGRAPH)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("nested.revocation", graph));
            var root = waiting(handle);
            signal(
                    handle,
                    root,
                    true,
                    root.request().metadata().require("contentHash", String.class));
            if (stage != GraphEvolutionAuthorization.Stage.BEFORE_COMPILE) {
                var nested = waiting(handle);
                signal(
                        handle,
                        nested,
                        true,
                        nested.request().metadata().require("contentHash", String.class));
            }
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(1, factories.get());
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            released(engine);
        }
    }

    @Test
    void aPreviousScopesApprovalCannotApproveTheNextNewGraph() throws Exception {
        var factories = new AtomicInteger();
        var policy =
                policy(
                        tasks(factories),
                        GraphEvolutionMode.REWRITE_SELF,
                        authorization(true, Duration.ofSeconds(5), request -> true));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        proposal(
                                                                2,
                                                                GraphEvolutionMode.REWRITE_SELF)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("nested.bad.hash", graph));
            var root = waiting(handle);
            var previous = root.request().metadata().require("contentHash", String.class);
            signal(handle, root, true, previous);
            var nested = waiting(handle);
            signal(handle, nested, true, previous);
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(1, factories.get());
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancellationAndAuthorizationTimeoutRemainResponsiveToABlockedHostCallback(boolean cancel)
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var factories = new AtomicInteger();
        var policy =
                policy(
                        tasks(factories),
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization(
                                false,
                                Duration.ofMillis(500),
                                request -> {
                                    entered.countDown();
                                    boolean done = false;
                                    while (!done)
                                        try {
                                            release.await();
                                            done = true;
                                        } catch (InterruptedException ignored) {
                                        }
                                    return true;
                                }));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        proposal(
                                                                2,
                                                                GraphEvolutionMode
                                                                        .EXECUTE_SUBGRAPH)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("authorization.blocked", graph));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                if (cancel) assertTrue(handle.cancel());
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertFalse(result.isSucceed());
                assertEquals(0, factories.get());
                assertEquals(1, engine.runningTaskCount());
                if (cancel) assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                else
                    assertEquals(
                            GraphEvolutionException.Reason.DEADLINE,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                release.countDown();
                until(() -> engine.runningTaskCount() == 0);
                assertEquals(0, factories.get());
                released(engine);
            } finally {
                release.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"cancel", "deny", "timeout", "exception"})
    void approvalFailuresReleaseTheOriginalWaitQuotaWithoutRunningAFactory(String reason)
            throws Exception {
        var factories = new AtomicInteger();
        var auth =
                new GraphEvolutionAuthorization(
                        AUTH,
                        Duration.ofSeconds(3),
                        Optional.of(
                                new GraphEvolutionAuthorization.Approval(
                                        Duration.ofMillis(500), 65536)),
                        request -> {
                            if (reason.equals("exception"))
                                throw new IllegalStateException("private-secret-marker");
                            return true;
                        });
        var policy = policy(tasks(factories), GraphEvolutionMode.EXECUTE_SUBGRAPH, auth);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        proposal(
                                                                2,
                                                                GraphEvolutionMode
                                                                        .EXECUTE_SUBGRAPH)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("approval.failures", graph));
            if (!reason.equals("exception")) {
                var wait = waiting(handle);
                if (reason.equals("cancel")) handle.cancel();
                else if (reason.equals("deny"))
                    signal(
                            handle,
                            wait,
                            false,
                            wait.request().metadata().require("contentHash", String.class));
            }
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertFalse(result.isSucceed());
            assertEquals(0, factories.get());
            assertFalse(String.valueOf(result.cause()).contains("private-secret-marker"));
            if (reason.equals("timeout"))
                assertEquals(
                        WaitSnapshot.Phase.TIMED_OUT,
                        handle.waitSnapshots().values().iterator().next().phase());
            released(engine);
        }
    }

    @Test
    void acceptedOperationReplaysTheReceiptWithoutCallingTheHostPolicyOrRequestingAnotherApproval()
            throws Exception {
        var factories = new AtomicInteger();
        var checks = new AtomicInteger();
        var policy =
                policy(
                        tasks(factories),
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization(
                                true,
                                Duration.ofSeconds(5),
                                request -> {
                                    checks.incrementAndGet();
                                    return true;
                                }));
        var request = proposal(0, GraphEvolutionMode.EXECUTE_SUBGRAPH);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("authorization.replay", graph));
            var wait = waiting(handle);
            signal(
                    handle,
                    wait,
                    true,
                    wait.request().metadata().require("contentHash", String.class));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(3, checks.get());
            assertEquals(1, factories.get());
            assertEquals(1, handle.waitSnapshots().size());
            released(engine);
        }
    }
}
