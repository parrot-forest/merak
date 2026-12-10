package merak.agent;

import merak.MerakEngine;
import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class AgentAuthorizationTest {
    private static ToolDescriptor descriptor(boolean approval, CancellationCapability capability) {
        return new ToolDescriptor(
                new TaskReference("mock.write", "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.WRITE,
                TaskDescriptor.Recovery.NONE,
                Duration.ofSeconds(3),
                "write",
                2,
                1,
                Set.of("write"),
                approval,
                capability);
    }

    private static ToolCall call(String id) {
        return new ToolCall(
                id, new TaskReference("mock.write", "1"), Values.of("argument", "frozen-marker"));
    }

    private static CompletionStage<ModelResponse> response(AgentAction action) {
        return CompletableFuture.completedFuture(
                new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
    }

    private static AgentDefinition definition(
            ToolDescriptor descriptor, ToolClient client, ToolAuthorizer authorizer) {
        var registry = new ToolRegistry().register(descriptor, client);
        return new AgentDefinition(
                new TaskReference("model", "1"),
                (request, context) ->
                        context.attempt().node().iteration() == 1
                                ? response(
                                        new AgentAction.CallTools(
                                                List.of(call("one"), call("two"))))
                                : response(new AgentAction.Finish(Values.of("answer", 42))),
                Values.empty(),
                "rules",
                registry,
                Set.of(descriptor.reference()),
                Set.of("write"),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                new ToolAuthorizationPolicy(
                        new TaskReference("host.authorization", "1"), authorizer),
                java.util.Optional.empty());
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

    @Test
    void permissionRevokedWhileWaitingIsRecheckedAfterApprovalWithoutStartingAnySdk()
            throws Exception {
        var allowed = new AtomicBoolean(true);
        var invoked = new AtomicInteger();
        var stages = new CopyOnWriteArrayList<ToolAuthorizationRequest.Stage>();
        var definition =
                definition(
                        descriptor(true, CancellationCapability.CONFIRMABLE),
                        (call, context) -> {
                            invoked.incrementAndGet();
                            return CompletableFuture.completedFuture(Values.empty());
                        },
                        request -> {
                            assertEquals(
                                    "frozen-marker",
                                    request.call().arguments().require("argument", String.class));
                            stages.add(request.stage());
                            return allowed.get();
                        });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(AgentJobs.job("revoked", definition, AgentInput.goal("query")));
            var wait = waiting(handle);
            allowed.set(false);
            var event =
                    wait.event(
                            UUID.randomUUID(),
                            Values.copyOf(
                                    Map.of(
                                            "approved",
                                            true,
                                            "contentHash",
                                            wait.request()
                                                    .metadata()
                                                    .require("contentHash", String.class))));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            var result = handle.await();
            assertInstanceOf(ToolAuthorizationException.class, result.cause());
            assertEquals(0, invoked.get());
            assertTrue(
                    stages.containsAll(
                            List.of(
                                    ToolAuthorizationRequest.Stage.DECISION,
                                    ToolAuthorizationRequest.Stage.BEFORE_WAIT,
                                    ToolAuthorizationRequest.Stage.AFTER_APPROVAL)));
            assertFalse(stages.contains(ToolAuthorizationRequest.Stage.BEFORE_INVOKE));
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = ToolAuthorizationRequest.Stage.class,
            names = {"DECISION", "BEFORE_BATCH", "BEFORE_INVOKE"})
    void revocationAtEachRemainingBoundaryRejectsBeforeAnySdkCall(
            ToolAuthorizationRequest.Stage boundary) throws Exception {
        var invoked = new AtomicInteger();
        var checked = new ConcurrentHashMap<ToolAuthorizationRequest.Stage, AtomicInteger>();
        var definition =
                definition(
                        descriptor(false, CancellationCapability.UNSUPPORTED),
                        (call, context) -> {
                            invoked.incrementAndGet();
                            return CompletableFuture.completedFuture(Values.empty());
                        },
                        request -> {
                            checked.computeIfAbsent(request.stage(), ignored -> new AtomicInteger())
                                    .incrementAndGet();
                            return request.stage() != boundary;
                        });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(AgentJobs.job("boundary", definition, AgentInput.goal("query")))
                            .await();
            assertFalse(result.isSucceed());
            assertEquals(0, invoked.get());
            assertTrue(checked.containsKey(boundary));
            assertTrue(
                    result.cause() instanceof ToolAuthorizationException
                            || "TOOL_AUTHORIZATION_REJECTED".equals(result.cause().getMessage()));
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }

    @Test
    void failureOfSecondBatchAuthorizationDoesNotPartiallyDispatchTheFirstTool() throws Exception {
        var invoked = new AtomicInteger();
        var definition =
                definition(
                        descriptor(false, CancellationCapability.REQUEST_ONLY),
                        (call, context) -> {
                            invoked.incrementAndGet();
                            return CompletableFuture.completedFuture(Values.empty());
                        },
                        request ->
                                request.stage() != ToolAuthorizationRequest.Stage.BEFORE_BATCH
                                        || !request.call().id().equals("two"));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(AgentJobs.job("atomic", definition, AgentInput.goal("query")))
                            .await();
            assertInstanceOf(ToolAuthorizationException.class, result.cause());
            assertEquals(0, invoked.get());
        }
    }

    @Test
    void policyExceptionFailsClosedAndDoesNotExposeTheHostMessageOrCredentials() throws Exception {
        var invoked = new AtomicInteger();
        var definition =
                definition(
                        descriptor(false, CancellationCapability.UNSUPPORTED),
                        (call, context) -> {
                            invoked.incrementAndGet();
                            return null;
                        },
                        request -> {
                            throw new java.io.IOException("private-host-secret-marker");
                        });
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("failed_policy", definition, AgentInput.goal("query")));
            var result = handle.await();
            assertInstanceOf(ToolAuthorizationException.class, result.cause());
            assertEquals(
                    ToolAuthorizationException.Reason.POLICY_FAILED,
                    ((ToolAuthorizationException) result.cause()).reason());
            assertNull(result.cause().getCause());
            assertFalse(result.cause().toString().contains("private-host-secret-marker"));
            assertFalse(
                    handle.plan().orElseThrow().toJson().contains("private-host-secret-marker"));
            assertEquals(0, invoked.get());
        }
    }

    @Test
    void policyCannotGrantOutsideTheFixedSessionScopes() throws Exception {
        var authorizationCalls = new AtomicInteger();
        var invoked = new AtomicInteger();
        var original =
                definition(
                        descriptor(false, CancellationCapability.UNSUPPORTED),
                        (call, context) -> {
                            invoked.incrementAndGet();
                            return null;
                        },
                        request -> {
                            authorizationCalls.incrementAndGet();
                            return true;
                        });
        var definition =
                new AgentDefinition(
                        original.model(),
                        original.modelClient(),
                        original.modelConfiguration(),
                        original.systemInstructions(),
                        original.tools(),
                        original.allowedTools(),
                        Set.of(),
                        original.outputSchema(),
                        original.limits(),
                        original.authorizationPolicy(),
                        java.util.Optional.empty());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "scope_bound", definition, AgentInput.goal("query")))
                            .await();
            assertEquals("TOOL_PERMISSION_DENIED", result.cause().getMessage());
            assertEquals(0, invoked.get());
            assertEquals(0, authorizationCalls.get());
        }
    }

    @Test
    void slowAuthorizationRunsOnWorkerWhileOwnerCancellationRemainsResponsive() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var invoked = new AtomicInteger();
        var definition =
                definition(
                        descriptor(false, CancellationCapability.CONFIRMABLE),
                        (call, context) -> {
                            invoked.incrementAndGet();
                            return null;
                        },
                        request -> {
                            if (request.stage() == ToolAuthorizationRequest.Stage.BEFORE_INVOKE) {
                                entered.countDown();
                                boolean done = false;
                                while (!done)
                                    try {
                                        release.await();
                                        done = true;
                                    } catch (InterruptedException ignored) {
                                    }
                            }
                            return true;
                        });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                AgentJobs.job(
                                        "slow_authorization",
                                        definition,
                                        AgentInput.goal("query")));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .status());
                assertEquals(1, engine.runningTaskCount());
                assertEquals(0, invoked.get());
            } finally {
                release.countDown();
            }
            eventually(
                    () ->
                            engine.runningTaskCount() == 0
                                    && engine.asyncOperationStatistics().inFlight() == 0);
            assertEquals(0, invoked.get());
        }
    }

    @Test
    void policyVersionAndCancellationDeclarationArePartOfPlanIdentity() {
        var first =
                definition(
                        descriptor(false, CancellationCapability.REQUEST_ONLY),
                        (call, context) -> null,
                        request -> true);
        var input = AgentInput.goal("query");
        var firstPlan = new AgentController(first).graph().plan().toJson();
        var second =
                new AgentDefinition(
                        first.model(),
                        first.modelClient(),
                        first.modelConfiguration(),
                        first.systemInstructions(),
                        first.tools(),
                        first.allowedTools(),
                        first.grantedScopes(),
                        first.outputSchema(),
                        first.limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("host.authorization", "2"), request -> true),
                        java.util.Optional.empty());
        assertNotEquals(firstPlan, new AgentController(second).graph().plan().toJson());
        var cancellation =
                definition(
                        descriptor(false, CancellationCapability.CONFIRMABLE),
                        (call, context) -> null,
                        request -> true);
        assertNotEquals(firstPlan, new AgentController(cancellation).graph().plan().toJson());
        var graph = new AgentController(first).graph();
        var body = graph.nodes().get("agent.loop").loops().get("agent.rounds").graph();
        var model = (TaskBinding) body.nodes().get("model").pipeline().get(0);
        assertEquals(
                "host.authorization",
                AgentDocuments.object(
                                model.configuration().get("authorizationPolicy").orElseThrow())
                        .require("type", String.class));
        var template = body.nodes().get("scatter").fanOuts().values().iterator().next().graph();
        var binding = (TaskBinding) template.nodes().get("tool.0").pipeline().get(0);
        assertEquals(
                "REQUEST_ONLY",
                binding.configuration().require("cancellationCapability", String.class));
        assertEquals(
                CancellationCapability.REQUEST_ONLY,
                AgentContractTest.tool("legacy", 0, 1).cancellationCapability());
    }
}
