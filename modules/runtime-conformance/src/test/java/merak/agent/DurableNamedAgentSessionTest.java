package merak.agent;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Comprehensive verification for Phase 1: Durable Named Multi-Agent Sessions, JDBC Crash/Suspend
 * Takeover Recovery, Session RESUME (epoch increment + prior conversation history), and Collision/
 * Contract Safety Guards.
 */
@Timeout(30)
class DurableNamedAgentSessionTest {

    private static AgentDefinition definition(String name, ModelClient client) {
        return new AgentDefinition(
                new TaskReference(name, "1"),
                client,
                Values.empty(),
                "system-rules-" + name,
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                ToolAuthorizationPolicy.declaredScopes(),
                Optional.empty());
    }

    private static FanOutDefinition child(
            AgentDefinition definition, AgentSessionOptions options, String fanOutName) {
        return new FanOutDefinition(
                fanOutName,
                AgentJobs.graph(definition, options)
                        .withOutputMapping(
                                Map.of(
                                        "agent",
                                        ValueBinding.required(
                                                ValueReference.result("agent.result", "agent")))),
                new FanOutLimits(1, 2, 12, 1, 65536, 65536),
                FanOutDefinition.FailurePolicy.FAIL_FAST,
                FanOutDefinition.ResultMode.SINGLE_CHILD);
    }

    private static TaskBinding launchTask(String id, FanOutDefinition child, String goal) {
        var desc =
                new TaskDescriptor(
                        new TaskReference("test.launch." + id, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var reg =
                new TaskRegistry()
                        .registerVersion(
                                desc,
                                cfg ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                child.name(),
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "agent",
                                                                                Values.of(
                                                                                        "agentInput",
                                                                                        AgentInput.goal(
                                                                                                        goal)
                                                                                                .toValues()
                                                                                                .asMap()))))));
        return reg.bind(desc.reference(), Values.empty());
    }

    private static TaskBinding mergeTask(String id, String firstNode, String secondNode) {
        var desc =
                new TaskDescriptor(
                        new TaskReference("test.merge." + id, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var reg =
                new TaskRegistry()
                        .registerVersion(
                                desc,
                                cfg ->
                                        context -> {
                                            context.setResult(
                                                    "first",
                                                    AgentResult.from(context.input(firstNode))
                                                            .output()
                                                            .require("text", String.class));
                                            context.setResult(
                                                    "second",
                                                    AgentResult.from(context.input(secondNode))
                                                            .output()
                                                            .require("text", String.class));
                                        });
        return reg.bind(desc.reference(), Values.empty());
    }

    @Test
    void durableGraphExposesReplaySafeWhileEphemeralRemainsRecoveryNone() {
        var def =
                definition(
                        "m",
                        (req, ctx) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("text", "ok")),
                                                new ModelResponse.Usage(1, 1, 0))));

        var ephemeral = AgentJobs.graph(def, "s1");
        var durable = AgentJobs.durableGraph(def, "s1");
        var resumable = AgentJobs.resumableGraph(def, "s1");

        var epInit = (TaskBinding) ephemeral.nodes().get("agent.loop").pipeline().get(0);
        var durInit = (TaskBinding) durable.nodes().get("agent.loop").pipeline().get(0);
        var resInit = (TaskBinding) resumable.nodes().get("agent.loop").pipeline().get(0);

        assertEquals(TaskDescriptor.Recovery.NONE, epInit.descriptor().recovery());
        assertEquals(TaskDescriptor.Recovery.REPLAY_SAFE, durInit.descriptor().recovery());
        assertEquals(TaskDescriptor.Recovery.REPLAY_SAFE, resInit.descriptor().recovery());
    }

    @Test
    void durableNamedMultiAgentTeamSurvivesJdbcSuspendAndCrossEngineTakeover(@TempDir Path dir)
            throws Exception {
        var dataSource = new JdbcDataSource();
        dataSource.setURL(
                "jdbc:h2:file:"
                        + dir.resolve("durable-team")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");

        var writerStarted = new CountDownLatch(1);
        var writerGate = new CompletableFuture<ModelResponse>();
        var plannerCalls = new AtomicInteger(0);
        var writerCalls = new AtomicInteger(0);
        var resumedResponses = new ConcurrentHashMap<String, ModelResponse>();

        ReconcilingModelClient plannerClient =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("planner.reconcile", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        plannerCalls.incrementAndGet();
                        var resp =
                                new ModelResponse(
                                        new AgentAction.Finish(Values.of("text", "plan-v1")),
                                        new ModelResponse.Usage(4, 2, 10));
                        resumedResponses.put(context.operationKey(), resp);
                        return CompletableFuture.completedStage(resp);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        var existing = resumedResponses.get(context.operationKey());
                        return CompletableFuture.completedStage(
                                existing != null
                                        ? AgentOperationResolution.completed(existing)
                                        : AgentOperationResolution.notStarted());
                    }
                };

        ReconcilingModelClient writerClient =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("writer.reconcile", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int call = writerCalls.incrementAndGet();
                        if (call == 1) {
                            writerStarted.countDown();
                            return writerGate;
                        }
                        var resp =
                                new ModelResponse(
                                        new AgentAction.Finish(Values.of("text", "draft-after-resume")),
                                        new ModelResponse.Usage(6, 5, 20));
                        resumedResponses.put(context.operationKey(), resp);
                        return CompletableFuture.completedStage(resp);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        var existing = resumedResponses.get(context.operationKey());
                        return CompletableFuture.completedStage(
                                existing != null
                                        ? AgentOperationResolution.completed(existing)
                                        : AgentOperationResolution.notStarted());
                    }
                };

        var plannerDef = definition("planner-model", plannerClient);
        var writerDef = definition("writer-model", writerClient);
        var plannerChild = child(plannerDef, AgentSessionOptions.durable("planner"), "planner");
        var writerChild = child(writerDef, AgentSessionOptions.durable("writer"), "writer");

        var teamGraph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "plan",
                                List.of(),
                                plannerChild,
                                launchTask("plan", plannerChild, "design-outline"))
                        .fanOutNode(
                                "write",
                                List.of("plan"),
                                writerChild,
                                launchTask("write", writerChild, "write-chapter"))
                        .node("done", List.of("plan", "write"), mergeTask("done", "plan", "write"))
                        .build();

        var graphs = new GraphRegistry();
        graphs.publish("durable.team", "1", "handlers.1", teamGraph, null);
        var published = graphs.resolveVersion("durable.team", "1");

        try (var store = new JdbcRunStore(dataSource)) {
            UUID runId;
            // Engine 1 starts run, finishes planner, then suspends while writer is in flight
            try (var engine1 =
                    MerakEngine.createAndStart(
                            RuntimeTestConfiguration.builder()
                                    .workerThreads(2)
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine1.submitDurable(MerakJob.published("team-job", published))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                runId = handle.id();
                assertTrue(writerStarted.await(8, TimeUnit.SECONDS));
                engine1.suspend(runId).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }

            // Engine 2 takes over the persisted multi-agent team from JDBC!
            try (var engine2 =
                    MerakEngine.createAndStart(
                            RuntimeTestConfiguration.builder()
                                    .workerThreads(2)
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var resumed = engine2.resume(runId).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var result = resumed.await();
                assertTrue(result.isSucceed(), () -> "Takeover failed: " + result.cause());
                assertEquals("plan-v1", result.result().require("first", String.class));
                assertEquals("draft-after-resume", result.result().require("second", String.class));
                // Planner was NOT re-executed after takeover!
                assertEquals(1, plannerCalls.get());
                assertEquals(6, AgentEvent.latestUsage(resumed, "planner").orElseThrow().spentTokens().intValueExact());
                assertEquals(11, AgentEvent.latestUsage(resumed, "writer").orElseThrow().spentTokens().intValueExact());
                assertEquals("FINISHED", AgentEvent.latestSessionMetadata(resumed, "writer").orElseThrow().require("status", String.class));
            }
        }
    }

    @Test
    void resumableNamedSessionReopensFinishedSessionWithPriorHistoryAndAdvancesEpoch()
            throws Exception {
        var seenPriorDraft = new CompletableFuture<Boolean>();
        var writerCalls = new AtomicInteger(0);
        var writerDef =
                definition(
                        "writer",
                        (request, context) -> {
                            int turn = writerCalls.incrementAndGet();
                            if (turn == 1) {
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(
                                                        Values.of("text", "draft-v1")),
                                                new ModelResponse.Usage(3, 2, 10)));
                            }
                            boolean foundPrior =
                                    request.context().stream()
                                            .anyMatch(
                                                    m ->
                                                            m.source()
                                                                            == AgentMessage.Source
                                                                                    .ASSISTANT
                                                                    && "draft-v1"
                                                                            .equals(
                                                                                    m.content()
                                                                                            .get("text")
                                                                                            .orElse(null)));
                            seenPriorDraft.complete(foundPrior);
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("text", "draft-v2")),
                                            new ModelResponse.Usage(4, 3, 15)));
                        });

        var epoch1 = child(writerDef, AgentSessionOptions.durable("author"), "epoch1");
        var epoch2 = child(writerDef, AgentSessionOptions.resume("author"), "epoch2");

        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode("draft1", List.of(), epoch1, launchTask("d1", epoch1, "write v1"))
                        .fanOutNode(
                                "draft2",
                                List.of("draft1"),
                                epoch2,
                                launchTask("d2", epoch2, "revise based on review"))
                        .node("done", List.of("draft1", "draft2"), mergeTask("m", "draft1", "draft2"))
                        .build();

        try (var engine =
                MerakEngine.createAndStart(RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("resume-session-test", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> "Resume failed: " + result.cause());
            assertEquals("draft-v1", result.result().require("first", String.class));
            assertEquals("draft-v2", result.result().require("second", String.class));
            assertTrue(seenPriorDraft.get(5, TimeUnit.SECONDS), "Resumed epoch must see prior ASSISTANT draft-v1");

            var meta = AgentEvent.latestSessionMetadata(handle, "author").orElseThrow();
            assertEquals(2, ((Number) meta.get("epoch").orElseThrow()).intValue());
            assertEquals("FINISHED", meta.require("status", String.class));
            assertEquals(12L, ((Number) meta.get("cumulativeTokens").orElseThrow()).longValue());
            assertEquals(25L, ((Number) meta.get("cumulativeCostMicros").orElseThrow()).longValue());
        }
    }

    @Test
    void durableNamedSessionRejectsDuplicateOwnerWithoutResumeAndContractMismatch()
            throws Exception {
        var calls = new AtomicInteger(0);
        var defA =
                definition(
                        "mA",
                        (req, ctx) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("text", "ok")),
                                            new ModelResponse.Usage(1, 1, 0)));
                        });
        var defB =
                definition(
                        "mB",
                        (req, ctx) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("text", "ok")),
                                            new ModelResponse.Usage(1, 1, 0)));
                        });

        // 1. Different owner without RESUME fails before 2nd model call
        var c1 = child(defA, AgentSessionOptions.durable("dup"), "c1");
        var c2 = child(defA, AgentSessionOptions.durable("dup"), "c2");
        var dupGraph =
                ActorAgentGraph.builder()
                        .fanOutNode("n1", List.of(), c1, launchTask("n1", c1, "one"))
                        .fanOutNode("n2", List.of("n1"), c2, launchTask("n2", c2, "two"))
                        .build();

        // 2. RESUME with mismatched AgentDefinition contract fails before 2nd model call
        var m1 = child(defA, AgentSessionOptions.durable("mismatch"), "m1");
        var m2 = child(defB, AgentSessionOptions.resume("mismatch"), "m2");
        var mismatchGraph =
                ActorAgentGraph.builder()
                        .fanOutNode("n1", List.of(), m1, launchTask("m1", m1, "one"))
                        .fanOutNode("n2", List.of("n1"), m2, launchTask("m2", m2, "two"))
                        .build();

        try (var engine = MerakEngine.createAndStart(RuntimeTestConfiguration.builder().build())) {
            var r1 = engine.submit(MerakJob.of("dup-durable", dupGraph)).await();
            assertFalse(r1.isSucceed());
            assertEquals(1, calls.get());

            calls.set(0);
            var r2 = engine.submit(MerakJob.of("mismatch-resume", mismatchGraph)).await();
            assertFalse(r2.isSucceed());
            assertEquals(1, calls.get());
        }
    }
}
