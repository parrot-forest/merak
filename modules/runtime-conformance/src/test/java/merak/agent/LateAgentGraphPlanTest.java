package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class LateAgentGraphPlanTest {
    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode -> Stream.of(false, true).map(timeout -> Arguments.of(mode, timeout)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void cancelledOrExpiredAgentSettlesALatePlanWithoutCompilingOrCreatingItsStructure(
            GraphEvolutionMode mode, boolean timeout) throws Exception {
        var reference = new TaskReference("late.unit", "1");
        var factories = new AtomicInteger();
        var models = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    throw new AssertionError("A late plan cannot construct tasks");
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(reference)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "late",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("execute")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))));
        var plan =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "late", 0, GraphPatch.builder().addNode(node).build())
                        : new GraphEvolutionRequest(
                                "late",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var response = new CompletableFuture<ModelResponse>();
        var started = new CountDownLatch(1);
        var definition =
                new AgentDefinition(
                                new TaskReference("model", "1"),
                                (request, context) -> {
                                    models.incrementAndGet();
                                    started.countDown();
                                    return response;
                                },
                                Values.empty(),
                                "rules",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .deadline(
                                                timeout
                                                        ? Duration.ofMillis(600)
                                                        : Duration.ofSeconds(10))
                                        .modelTimeout(Duration.ofSeconds(5))
                                        .build(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(AgentJobs.job("late.plan", definition, AgentInput.goal("plan")));
            assertTrue(started.await(4, TimeUnit.SECONDS));
            if (!timeout) assertTrue(handle.cancel());
            var result = handle.completion().toCompletableFuture().get(4, TimeUnit.SECONDS);
            assertEquals(
                    timeout ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    result.status());
            var nodes = handle.nodeSnapshots();
            var topology = handle.topologySnapshots();
            var usage = handle.graphEvolutionUsage();
            assertTrue(
                    response.complete(
                            new ModelResponse(
                                    new AgentAction.EvolveGraph(plan),
                                    new ModelResponse.Usage(1, 1, 0))));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.asyncOperationStatistics().inFlight() != 0
                                || AgentEvent.latestUsage(handle)
                                                .orElseThrow()
                                                .spentTokens()
                                                .intValueExact()
                                        != 2) Thread.sleep(1);
                    });
            assertSame(result, handle.await());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(topology, handle.topologySnapshots());
            assertEquals(usage, handle.graphEvolutionUsage());
            usage.ifPresent(
                    value -> {
                        assertEquals(0, value.proposedOperations());
                        assertEquals(0, value.validationAttempts());
                    });
            assertTrue(handle.graphEvolutions(8, 65536).operations().isEmpty());
            assertEquals(0, factories.get());
            assertEquals(1, models.get());
            var settled = AgentEvent.latestUsage(handle).orElseThrow();
            assertTrue(settled.sealed());
            assertEquals(0, settled.uncertainRequests());
            assertEquals(0, settled.inFlightRequests());
            assertEquals(java.math.BigInteger.ZERO, settled.reservedTokens());
        } finally {
            response.complete(
                    new ModelResponse(
                            new AgentAction.Fail("cleanup"), new ModelResponse.Usage(0, 0, 0)));
        }
    }
}
