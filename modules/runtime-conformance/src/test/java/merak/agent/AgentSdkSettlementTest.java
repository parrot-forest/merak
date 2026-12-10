package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

/** 真实ModelClient回调经结算通道自动记账；这是流水线适配验证，尚非AgentJobs完整迁移。 */
@Timeout(25)
class AgentSdkSettlementTest {
    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void workerInitiatesSdkAndLateResponseAutomaticallySettlesWithoutReopeningRun(
            boolean durable, boolean overreported) throws Exception {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var response = new CompletableFuture<ModelResponse>();
        var received =
                new CompletableFuture<AgentSessionAccess.Committed<AgentSessionState.Operation>>();
        var started = new CountDownLatch(1);
        var invocations = new AtomicInteger();
        var permit = new AtomicReference<TaskStateAccess.Settlement>();
        ModelClient client =
                (request, control) -> {
                    assertTrue(
                            Thread.currentThread()
                                    .getName()
                                    .startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
                    invocations.incrementAndGet();
                    assertEquals(1, request.usage().modelCalls());
                    started.countDown();
                    return response;
                };
        var registry = new TaskRegistry();
        var prepare = new TaskReference("prepare", "1");
        var model = new TaskReference("model", "1");
        var limits = AgentSessionStateTest.limits();
        registry.registerVersion(
                new TaskDescriptor(
                        prepare,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        (AsyncTask)
                                context -> {
                                    var ledger =
                                            new AgentSessionAccess(
                                                    context.state(),
                                                    AgentSessionStateTest.CONTRACT,
                                                    limits,
                                                    List.of());
                                    return ledger.update(
                                                    session -> {
                                                        session.reserveModel(
                                                                "model",
                                                                AgentSessionStateTest.REQUEST);
                                                        return session.start("model");
                                                    })
                                            .thenApply(
                                                    saved ->
                                                            new TaskOutcome(
                                                                    Values.of(
                                                                            "usage",
                                                                            AgentDocuments.usage(
                                                                                    saved.usage())),
                                                                    Values.empty(),
                                                                    java.util.Optional.empty(),
                                                                    java.util.Optional.empty(),
                                                                    java.util.Optional.empty(),
                                                                    java.util.Optional.empty(),
                                                                    java.util.Optional.empty()));
                                });
        registry.registerVersion(
                new TaskDescriptor(
                        model,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        (AsyncTask)
                                context -> {
                                    var settlement = context.state().settlement();
                                    permit.set(settlement);
                                    var ledger =
                                            new AgentSessionAccess(
                                                    settlement,
                                                    AgentSessionStateTest.CONTRACT,
                                                    limits,
                                                    List.of());
                                    var request =
                                            new ModelRequest(
                                                    model,
                                                    Values.empty(),
                                                    "answer",
                                                    List.of(),
                                                    List.of(),
                                                    limits.modelTokenReservation(),
                                                    limits.modelCostReservationMicros(),
                                                    ConfigurationSchema.anyObject(),
                                                    AgentDocuments.usage(
                                                            context.output()
                                                                    .get("usage")
                                                                    .orElseThrow()),
                                                    limits.maxToolCalls(),
                                                    limits.maxTurns() - 1,
                                                    merak.api.Values.empty());
                                    return client.complete(
                                                    request,
                                                    new AgentCallContext(
                                                            context,
                                                            () -> false,
                                                            CancellationCapability.REQUEST_ONLY,
                                                            AgentCallContext.operationKey(
                                                                    context.attemptIdentity()
                                                                            .node())))
                                            .thenCompose(
                                                    result ->
                                                            ledger.update(
                                                                    session ->
                                                                            session.complete(
                                                                                    "model",
                                                                                    result.usage(),
                                                                                    AgentActionCodec
                                                                                            .toValues(
                                                                                                    result
                                                                                                            .action()))))
                                            .whenComplete(
                                                    (result, failure) -> {
                                                        if (failure == null)
                                                            received.complete(result);
                                                        else
                                                            received.completeExceptionally(failure);
                                                    })
                                            .thenApply(result -> TaskOutcome.empty());
                                });
        var graph =
                graphs.publish(
                                "sdk",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "model",
                                                List.of(),
                                                registry.bind(prepare, Values.empty()),
                                                registry.bind(model, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var config =
                merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(32).build();
        try (var store = new JdbcRunStore(source);
                var engine =
                        durable
                                ? MerakEngine.createAndStart(
                                        config.toBuilder()
                                                .extensions(new ExtensionRegistry())
                                                .durability(DurabilityOptions.using(store, graphs))
                                                .build())
                                : MerakEngine.createAndStart(config)) {
            var job = MerakJob.of("sdk", graph).withTimeout(Duration.ofSeconds(15));
            var handle =
                    durable
                            ? engine.submitDurable(job).toCompletableFuture().get()
                            : engine.submit(job);
            assertTrue(started.await(7, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            var original = handle.taskStateSnapshots();
            assertTrue(permit.get().isTerminalReconciliation());
            var usage =
                    overreported
                            ? new ModelResponse.Usage(
                                    Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE)
                            : new ModelResponse.Usage(7, 4, 5);
            response.complete(
                    new ModelResponse(new AgentAction.Finish(Values.of("answer", 42)), usage));
            var accounted = received.get(7, TimeUnit.SECONDS);
            assertEquals(overreported, accounted.value().budgetExceeded());
            assertTrue(accounted.usage().sealed());
            assertEquals(1, accounted.usage().modelCalls());
            assertEquals(0, accounted.usage().inFlightRequests());
            assertEquals(0, accounted.usage().uncertainRequests());
            assertEquals(
                    overreported
                            ? BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO)
                            : BigInteger.valueOf(11),
                    accounted.usage().spentTokens());
            assertEquals(1, invocations.get());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            var saved = permit.get().read(AgentSessionAccess.KEY).toCompletableFuture().get();
            assertEquals(
                    accounted.usage(),
                    AgentSessionState.restore(
                                    AgentSessionStateTest.CONTRACT, limits, List.of(), saved.data())
                            .usage());
            if (durable) {
                assertEquals(original, handle.taskStateSnapshots());
                assertEquals(RunState.CANCELLED, store.load(handle.id()).orElseThrow().state());
            }
            permit.get().close();
        }
    }
}
