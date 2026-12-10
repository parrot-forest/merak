package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AgentGraphAuthorizationCompositionTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static GraphEvolutionPolicy base(
            GraphEvolutionAuthorization auth, AtomicInteger factories) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
                                });
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(UNIT)
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                .authorization(auth)
                .build();
    }

    private static GraphEvolutionRequest proposal() {
        return GraphEvolutionRequest.subgraph(
                "plan",
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "work",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        UNIT.type(),
                                                                        "version",
                                                                        UNIT.version()))))))),
                Values.empty());
    }

    private static GraphEvolutionAuthorization auth(
            Duration callback,
            Duration approval,
            int bytes,
            GraphEvolutionAuthorization.Authorizer authorizer) {
        return new GraphEvolutionAuthorization(
                new TaskReference("host.original", "1"),
                callback,
                Optional.of(new GraphEvolutionAuthorization.Approval(approval, bytes)),
                authorizer);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anInheritedApprovalCannotWidenTheAgentLimitsEvenWhenTheAgentDoesNotRequestApproval(
            boolean additionalPolicy) {
        var factories = new AtomicInteger();
        var checks = new AtomicInteger();
        var original =
                auth(
                        Duration.ofSeconds(10),
                        Duration.ofSeconds(20),
                        65536,
                        request -> {
                            checks.incrementAndGet();
                            return true;
                        });
        var selected = AgentGraphPolicy.of(base(original, factories));
        if (additionalPolicy)
            selected =
                    selected.withAuthorization(
                            new AgentGraphAuthorizationPolicy(
                                    new TaskReference("host.agent", "1"),
                                    Set.of(),
                                    false,
                                    request -> true));
        var limits =
                AgentLimits.defaults().toBuilder()
                        .modelTimeout(Duration.ofSeconds(2))
                        .maxApprovalWait(Duration.ofMillis(500))
                        .maxEventBytes(4096)
                        .build();
        var runtime = selected.runtimePolicy(Set.of(), limits).authorization().orElseThrow();
        assertEquals(Duration.ofSeconds(2), runtime.timeout());
        assertEquals(Duration.ofMillis(500), runtime.approval().orElseThrow().timeout());
        assertEquals(4096, runtime.approval().orElseThrow().maxEventBytes());
        assertEquals(0, checks.get());
        assertEquals(0, factories.get());
    }

    @Test
    void bothAuthorizersMustPermitAndTheOriginalSmallerLimitsRemainInForce() throws Exception {
        var factories = new AtomicInteger();
        var originalChecks = new AtomicInteger();
        var agentChecks = new AtomicInteger();
        var original =
                auth(
                        Duration.ofMillis(100),
                        Duration.ofMillis(200),
                        2048,
                        request -> {
                            originalChecks.incrementAndGet();
                            return false;
                        });
        var selected =
                AgentGraphPolicy.of(base(original, factories))
                        .withAuthorization(
                                new AgentGraphAuthorizationPolicy(
                                        new TaskReference("host.agent", "1"),
                                        Set.of("execute"),
                                        true,
                                        request -> {
                                            agentChecks.incrementAndGet();
                                            return true;
                                        }));
        var runtime = selected.runtimePolicy(Set.of("execute"), AgentLimits.defaults());
        var authorization = runtime.authorization().orElseThrow();
        assertEquals(original.timeout(), authorization.timeout());
        assertEquals(original.approval(), authorization.approval());
        var attempt =
                new AttemptIdentity(
                        NodeIdentity.root(UUID.randomUUID(), "planner"),
                        1,
                        UUID.randomUUID(),
                        0,
                        1);
        assertFalse(
                authorization
                        .authorizer()
                        .authorize(
                                new GraphEvolutionAuthorization.Request(
                                        attempt,
                                        proposal(),
                                        runtime.contractHash(),
                                        0,
                                        GraphEvolutionAuthorization.Stage.BEFORE_COMPILE)));
        assertEquals(1, originalChecks.get());
        assertEquals(0, agentChecks.get());
        assertEquals(0, factories.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theInheritedApprovalActuallyExpiresAtTheNarrowedAgentDeadlineWithoutInvokingItsTask(
            boolean additionalPolicy) throws Exception {
        var factories = new AtomicInteger();
        var modelCalls = new AtomicInteger();
        var graph =
                base(
                        auth(
                                Duration.ofSeconds(10),
                                Duration.ofSeconds(20),
                                65536,
                                request -> true),
                        factories);
        var policy = AgentGraphPolicy.of(graph);
        if (additionalPolicy)
            policy =
                    policy.withAuthorization(
                            new AgentGraphAuthorizationPolicy(
                                    new TaskReference("agent.auth", "1"),
                                    Set.of(),
                                    false,
                                    request -> true));
        var limits =
                AgentLimits.defaults().toBuilder()
                        .modelTimeout(Duration.ofSeconds(2))
                        .maxApprovalWait(Duration.ofMillis(500))
                        .maxEventBytes(4096)
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("model", "1"),
                                (request, context) -> {
                                    modelCalls.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            new ModelResponse(
                                                    new AgentAction.EvolveGraph(proposal()),
                                                    new ModelResponse.Usage(2, 3, 0)));
                                },
                                Values.empty(),
                                "rules",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                limits,
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(policy);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "inherited.approval.deadline",
                                    definition,
                                    AgentInput.goal("plan")));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(0, factories.get());
            assertEquals(1, modelCalls.get());
            var wait = handle.waitSnapshots().values().iterator().next();
            assertEquals(Duration.ofMillis(500), wait.request().timeout());
            assertEquals(4096, wait.request().maxEventBytes());
            assertEquals(WaitSnapshot.Phase.TIMED_OUT, wait.phase());
        }
    }
}
