package example;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class DurableAgentPlanFeedbackConsumerTest {
    @TempDir Path directory;
    private static final String SESSION = "merak.agent.session.v1";
    private static final TaskReference UNIT = new TaskReference("consumer.feedback.unit", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (handle.waitSnapshots().values().stream()
                            .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)) {
                        assertFalse(handle.snapshot().orElseThrow().state().terminal());
                        Thread.sleep(1);
                    }
                });
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode, boolean malformed) {
        var node = new LinkedHashMap<String, Object>();
        node.put("id", "fresh");
        node.put("tasks", List.of(Map.of("type", UNIT.type(), "version", UNIT.version())));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) node.put("dependsOn", List.of("execute"));
        if (malformed) node.put("unknown_field", "private-plan-marker");
        return mode == GraphEvolutionMode.PATCH_SCOPE
                ? GraphEvolutionRequest.patch(
                        malformed ? "bad" : "good",
                        0,
                        GraphPatch.builder().addNode(Values.copyOf(node)).build())
                : new GraphEvolutionRequest(
                        malformed ? "bad" : "good",
                        mode,
                        0,
                        GraphDocument.of(
                                Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node)))),
                        Values.empty(),
                        null,
                        null,
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null);
    }

    private static Values feedback(ModelRequest request) {
        return request.context().stream()
                .filter(
                        message ->
                                message.source() == AgentMessage.Source.RUNTIME
                                        && message.content()
                                                .get("kind")
                                                .equals(Optional.of("graphPlan")))
                .reduce((first, last) -> last)
                .orElseThrow()
                .content();
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(false, true)
                                        .map(rejectAgain -> Arguments.of(mode, rejectAgain)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarKeepsRejectedPlanFeedbackAndItsRepairLimitAcrossTwoPublicTakeovers(
            GraphEvolutionMode mode, boolean rejectAgain) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var models = new AtomicInteger();
        var generated = new AtomicInteger();
        var queries = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    generated.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.feedback.handlers")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        ReconcilingModelClient client =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.feedback.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        queries.incrementAndGet();
                        throw new AssertionError(
                                "Committed model responses cannot be queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = models.incrementAndGet();
                        assertEquals(turn, request.usage().modelCalls());
                        AgentAction action;
                        if (turn == 1) action = new AgentAction.EvolveGraph(plan(mode, true));
                        else if (turn == 2 || turn == 3) {
                            var data = feedback(request);
                            assertEquals("REJECTED", data.require("status", String.class));
                            assertEquals("INVALID_DOCUMENT", data.require("reason", String.class));
                            assertEquals(
                                    plan(mode, true).contentHash(),
                                    data.require("contentHash", String.class));
                            assertFalse(data.asMap().toString().contains("private-plan-marker"));
                            assertEquals(0, generated.get());
                            assertEquals(
                                    2 * (turn - 1), request.usage().spentTokens().intValueExact());
                            action =
                                    turn == 2
                                            ? new AgentAction.AwaitEvent(
                                                    "continue", List.of(), Duration.ofSeconds(30))
                                            : new AgentAction.EvolveGraph(plan(mode, rejectAgain));
                        } else {
                            assertFalse(rejectAgain);
                            assertEquals(4, turn);
                            assertEquals(
                                    "COMPLETED", feedback(request).require("status", String.class));
                            assertEquals(
                                    plan(mode, false).contentHash(),
                                    feedback(request).require("contentHash", String.class));
                            assertEquals(1, generated.get());
                            action = new AgentAction.Finish(Values.of("answer", 42));
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                    }
                };
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.feedback.model", "1"),
                                client,
                                Values.empty(),
                                "rules",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(
                                new AgentGraphPolicy(
                                        policy,
                                        65536,
                                        1,
                                        java.util.Optional.empty(),
                                        java.util.Map.of()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.feedback.agent",
                        "1",
                        "consumer.feedback.handlers",
                        AgentJobs.graph(definition),
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:" + directory.resolve("agent").toAbsolutePath() + ";WRITE_DELAY=0");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot original;
            Values session;
            GraphEvolutionUsage evolution;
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
                                        AgentJobs.job(
                                                "consumer.feedback",
                                                graph,
                                                AgentInput.goal("plan"))));
                id = handle.id();
                original = waiting(handle);
                session = handle.taskStateSnapshots().get(SESSION).data();
                assertEquals(1, session.require("planFeedback", Map.class).size());
                evolution = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(0, evolution.appliedOperations());
                assertEquals(2, models.get());
                deadline = store.load(id).orElseThrow().deadline();
                await(engine.suspend(id));
            }
            for (int takeover = 0; takeover < 2; takeover++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.expiresAt(), wait.expiresAt());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(takeover + 2, wait.attempt().ownerEpoch());
                    assertEquals(session, handle.taskStateSnapshots().get(SESSION).data());
                    assertEquals(evolution, handle.graphEvolutionUsage().orElseThrow());
                    assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    assertEquals(2, models.get());
                    assertEquals(0, queries.get());
                    assertEquals(0, generated.get());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (takeover == 0) await(engine.suspend(id));
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        if (rejectAgain) {
                            assertTrue(result.isFailed());
                            assertInstanceOf(AgentBudgetExceededException.class, result.cause());
                        } else {
                            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                            var agent = AgentResult.from(result.result());
                            assertEquals(42, agent.output().require("answer", Integer.class));
                            assertTrue(agent.usage().sealed());
                            assertEquals(8, agent.usage().spentTokens().intValueExact());
                        }
                        assertEquals(rejectAgain ? 3 : 4, models.get());
                        assertEquals(rejectAgain ? 0 : 1, generated.get());
                        assertEquals(0, queries.get());
                        assertEquals(
                                rejectAgain ? 1 : 2,
                                handle.taskStateSnapshots()
                                        .get(SESSION)
                                        .data()
                                        .require("planFeedback", Map.class)
                                        .size());
                        assertEquals(
                                rejectAgain ? 0 : 1,
                                handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                        assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    }
                }
        }
    }
}
