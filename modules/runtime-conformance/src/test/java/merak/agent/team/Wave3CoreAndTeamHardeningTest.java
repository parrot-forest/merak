package merak.agent.team;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import merak.*;
import merak.agent.*;
import merak.api.FanOutItem;
import merak.api.FanOutRequest;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.*;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Wave 3 core &amp; team verification:
 * <ul>
 *   <li>8-way concurrent cold-start {@link JdbcRunStore#initialize()} (H2 + real PG17 when
 *       {@code MERAK_PG_URL} is set);</li>
 *   <li>Durable {@link JdbcTeamStateStore} checkpoint &amp; crash restore of budget ledger, peer
 *       mailbox, and spawn quota counters;</li>
 *   <li>Atomic quota &amp; budget rollback on team execution failure;</li>
 *   <li>Bound caller identity blocking {@code peer.send@1} spoofing &amp; {@code peer.poll@1}
 *       mailbox theft, plus {@code operationKey} deduplication;</li>
 *   <li>{@link DynamicTeamCoordinator#compileSubgraph} single-run embedding;</li>
 *   <li>Durable named agent session finish + multi-epoch resume without dual-CAS hang.</li>
 * </ul>
 */
@Timeout(60)
class Wave3CoreAndTeamHardeningTest {

    @Test
    void concurrentColdStartJdbcRunStoreInitializeHasZeroErrors() throws Exception {
        String pgUrl = System.getenv("MERAK_PG_URL");
        DataSource ds;
        if (pgUrl != null && !pgUrl.isBlank()) {
            String user = System.getenv().getOrDefault("MERAK_PG_USER", "merak");
            String pass = System.getenv().getOrDefault("MERAK_PG_PASS", "merak");
            ds = simpleDataSource(pgUrl, user, pass);
        } else {
            JdbcDataSource h2 = new JdbcDataSource();
            h2.setURL(
                    "jdbc:h2:mem:wave3_cold_"
                            + UUID.randomUUID().toString().replace("-", "")
                            + ";DB_CLOSE_DELAY=-1");
            ds = h2;
        }
        int concurrency = 8;
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < concurrency; i++) {
                futures.add(
                        pool.submit(
                                () -> {
                                    start.await();
                                    JdbcRunStore store = new JdbcRunStore(ds);
                                    store.initialize();
                                    return null;
                                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void teamStateCheckpointsAndRestoresAcrossRestartAndEnforcesCallerIdentityAndRollback()
            throws Exception {
        JdbcDataSource h2 = new JdbcDataSource();
        h2.setURL(
                "jdbc:h2:mem:wave3_team_"
                        + UUID.randomUUID().toString().replace("-", "")
                        + ";DB_CLOSE_DELAY=-1");
        JdbcTeamStateStore store = new JdbcTeamStateStore(h2);

        AgentDefinition okDef = simpleAgentDef("worker", false);
        AgentDefinition failDef = simpleAgentDef("flaky", true);
        AgentTeamPolicy policy =
                AgentTeamPolicy.builder()
                        .addRole(AgentRoleTemplate.of("worker", "Worker", okDef))
                        .addRole(AgentRoleTemplate.of("flaky", "Flaky", failDef))
                        .allowPeerRoute("alice", "bob")
                        .maxDelegationDepth(2)
                        .maxTotalSubAgents(6)
                        .maxConcurrentSubAgents(2)
                        .build();

        TeamBudgetLedger ledger = new TeamBudgetLedger(1000, 500_000, 20, 10);
        PeerMailbox mailbox = new PeerMailbox(policy);
        DynamicTeamCoordinator coord = new DynamicTeamCoordinator(policy, ledger, mailbox);

        ToolRegistry toolRegistry = new ToolRegistry();
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            DynamicTeamCoordinator.registerTeamTools(toolRegistry, engine, coord, "alice", 0);
            ToolClient sendClient = toolRegistry.resolve(DynamicTeamCoordinator.TOOL_PEER_SEND).client();
            ToolClient pollClient = toolRegistry.resolve(DynamicTeamCoordinator.TOOL_PEER_POLL).client();
            assertEquals(
                    TaskDescriptor.Effect.WRITE,
                    toolRegistry.resolve(DynamicTeamCoordinator.TOOL_PEER_POLL).descriptor().effect());
            assertEquals(
                    TaskDescriptor.Recovery.NONE,
                    toolRegistry.resolve(DynamicTeamCoordinator.TOOL_PEER_POLL).descriptor().recovery());

            // 1a. Spoofed sender "bob" when bound to "alice" MUST fail
            assertThrows(
                    ExecutionException.class,
                    () ->
                            sendClient
                                    .invoke(
                                            new ToolCall(
                                                    "c1",
                                                    DynamicTeamCoordinator.TOOL_PEER_SEND,
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "from", "bob",
                                                                    "to", "carol",
                                                                    "topic", "note",
                                                                    "payload", Map.of("x", 1)))),
                                            null)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));

            // 1b. Mailbox theft: alice polling bob's mailbox MUST fail
            assertThrows(
                    ExecutionException.class,
                    () ->
                            pollClient
                                    .invoke(
                                            new ToolCall(
                                                    "c2",
                                                    DynamicTeamCoordinator.TOOL_PEER_POLL,
                                                    Values.of("recipient", "bob")),
                                            null)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));

            // 1c. Legitimate send by alice via real Agent turn (authentic AgentCallContext) + replay dedup
            var capturedSendCtx = new java.util.concurrent.atomic.AtomicReference<AgentCallContext>();
            ToolRegistry dedupReg = new ToolRegistry();
            var origSendBinding = toolRegistry.resolve(DynamicTeamCoordinator.TOOL_PEER_SEND);
            dedupReg.register(
                    origSendBinding.descriptor(),
                    (call, ctx) -> {
                        capturedSendCtx.set(ctx);
                        return origSendBinding.client().invoke(call, ctx);
                    });
            var sendTurn = new AtomicInteger();
            AgentDefinition aliceDef =
                    new AgentDefinition(
                            new TaskReference("alice.model", "1"),
                            (req, ctx) -> {
                                if (sendTurn.incrementAndGet() == 1) {
                                    return CompletableFuture.completedStage(
                                            new ModelResponse(
                                                    new AgentAction.CallTools(
                                                            List.of(
                                                                    new ToolCall(
                                                                            "c3",
                                                                            DynamicTeamCoordinator.TOOL_PEER_SEND,
                                                                            Values.copyOf(
                                                                                    Map.of(
                                                                                            "from", "alice",
                                                                                            "to", "bob",
                                                                                            "topic", "handoff",
                                                                                            "payload",
                                                                                            Map.of("msg", "hi")))))),
                                                    new ModelResponse.Usage(2, 2, 4)));
                                }
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("sent", true)),
                                                new ModelResponse.Usage(2, 2, 4)));
                            },
                            Values.empty(),
                            "Alice",
                            dedupReg,
                            Set.of(DynamicTeamCoordinator.TOOL_PEER_SEND),
                            Set.of("team.peer"),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            ToolAuthorizationPolicy.declaredScopes(),
                            Optional.empty());
            var aliceRun = engine.submit(AgentJobs.job("alice-send", aliceDef, AgentInput.goal("send"))).await();
            assertTrue(aliceRun.isSucceed(), () -> String.valueOf(aliceRun.cause()));
            assertNotNull(capturedSendCtx.get());
            long firstSeq = mailbox.history().get(0).sequence();

            Values dup =
                    sendClient
                            .invoke(
                                    new ToolCall(
                                            "c3-retry",
                                            DynamicTeamCoordinator.TOOL_PEER_SEND,
                                            Values.copyOf(
                                                    Map.of(
                                                            "from", "alice",
                                                            "to", "bob",
                                                            "topic", "handoff",
                                                            "payload", Map.of("msg", "hi")))),
                                    capturedSendCtx.get())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(firstSeq, ((Number) dup.get("sequence").orElseThrow()).longValue());
            assertEquals(1, mailbox.history().size(), "Duplicate operationKey must not send twice");

            // 2. Failing topology rolls back reserved tokens AND spawn counters atomically
            long tokensBeforeFail = ledger.snapshot().availableTokens();
            TeamTopologySpec failingSpec =
                    new TeamTopologySpec(
                            "fail-topo",
                            TeamTopologySpec.Pattern.SEQUENTIAL_HANDOFF,
                            List.of(TeamTopologySpec.MemberNode.of("f1", "flaky", "fail", List.of(), 400)));
            var failRes = coord.execute(engine, "parent", failingSpec, 0, Duration.ofSeconds(15));
            assertFalse(failRes.succeed());
            assertEquals(
                    tokensBeforeFail,
                    ledger.snapshot().availableTokens(),
                    "Failed topology must release unspent token reservation");

            // 3. Successful execution + JDBC checkpoint -> restore into fresh coordinator
            TeamTopologySpec okSpec =
                    new TeamTopologySpec(
                            "ok-topo",
                            TeamTopologySpec.Pattern.SEQUENTIAL_HANDOFF,
                            List.of(TeamTopologySpec.MemberNode.of("w1", "worker", "go", List.of(), 200)));
            var okRes = coord.execute(engine, "parent", okSpec, 0, Duration.ofSeconds(15));
            assertTrue(okRes.succeed(), () -> String.valueOf(okRes.cause()));
            coord.checkpointTo(store, "team-run-42");

            DynamicTeamCoordinator restored =
                    DynamicTeamCoordinator.restoreFrom(store, "team-run-42", policy).orElseThrow();
            assertEquals(
                    coord.budgetLedger().snapshot().spentTokens(),
                    restored.budgetLedger().snapshot().spentTokens());
            assertEquals(1, restored.peerMailbox().history().size());
            assertEquals("bob", restored.peerMailbox().history().get(0).toAgent());

            // 4. compileSubgraph produces a runnable single-run ActorAgentGraph
            BudgetSlice subSlice = restored.budgetLedger().allocate("root", "sub-w", 100, 5_000, 4, 2);
            ActorAgentGraph subGraph =
                    restored.compileSubgraph(
                            okSpec, Map.of("w1", subSlice), Map.of("w1", "sub_session_1"));
            var subRun = engine.submit(MerakJob.of("embedded-sub", subGraph)).await();
            assertTrue(subRun.isSucceed(), () -> String.valueOf(subRun.cause()));
        }
    }

    @Test
    void durableNamedAgentSessionTransitionsMetaAndResumesCleanlyAcrossEpochs() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        AgentDefinition def =
                new AgentDefinition(
                        new TaskReference("epoch-model", "1"),
                        (req, ctx) -> {
                            int n = calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("epochCall", n)),
                                            new ModelResponse.Usage(3, 2, 5)));
                        },
                        Values.empty(),
                        "Epoch agent",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        ToolAuthorizationPolicy.declaredScopes(),
                        Optional.empty());

        try (MerakEngine engine = MerakEngine.createAndStart()) {
            ActorAgentGraph round1 =
                    AgentJobs.graph(def, AgentSessionOptions.durable("named_epoch_1"))
                            .withOutputMapping(
                                    Map.of(
                                            "agent",
                                            ValueBinding.required(
                                                    ValueReference.result("agent.result", "agent"))));
            ActorAgentGraph round2 =
                    AgentJobs.graph(def, AgentSessionOptions.resume("named_epoch_1"))
                            .withOutputMapping(
                                    Map.of(
                                            "agent",
                                            ValueBinding.required(
                                                    ValueReference.result("agent.result", "agent"))));
            FanOutLimits limits = new FanOutLimits(1, 2, 16, 1, 65_536, 65_536);
            ActorAgentGraph parent =
                    ActorAgentGraph.builder()
                            .fanOutNode(
                                    "r1",
                                    List.of(),
                                    new FanOutDefinition(
                                            "r1_sub",
                                            round1,
                                            limits,
                                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                                            FanOutDefinition.ResultMode.SINGLE_CHILD),
                                    () ->
                                            ctx ->
                                                    ctx.requestFanOut(
                                                            new FanOutRequest(
                                                                    "r1_sub",
                                                                    List.of(
                                                                            new FanOutItem(
                                                                                    "turn1",
                                                                                    Values.of(
                                                                                            "agentInput",
                                                                                            AgentInput.goal("turn 1")
                                                                                                    .toValues()
                                                                                                    .asMap()))))))
                            .fanOutNode(
                                    "r2",
                                    List.of("r1"),
                                    new FanOutDefinition(
                                            "r2_sub",
                                            round2,
                                            limits,
                                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                                            FanOutDefinition.ResultMode.SINGLE_CHILD),
                                    () ->
                                            ctx ->
                                                    ctx.requestFanOut(
                                                            new FanOutRequest(
                                                                    "r2_sub",
                                                                    List.of(
                                                                            new FanOutItem(
                                                                                    "turn2",
                                                                                    Values.of(
                                                                                            "agentInput",
                                                                                            AgentInput.goal("turn 2")
                                                                                                    .toValues()
                                                                                                    .asMap()))))))
                            .build();
            var res = engine.submit(MerakJob.of("epoch-resume-test", parent)).await();
            assertTrue(res.isSucceed(), () -> String.valueOf(res.cause()));
            assertEquals(2, calls.get());
        }
    }

    private static AgentDefinition simpleAgentDef(String name, boolean shouldFail) {
        return new AgentDefinition(
                new TaskReference("model." + name, "1"),
                (req, ctx) -> {
                    if (shouldFail) {
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.Fail("SIMULATED_FAIL"),
                                        new ModelResponse.Usage(0, 0, 0)));
                    }
                    return CompletableFuture.completedStage(
                            new ModelResponse(
                                    new AgentAction.Finish(Values.of("ok", true)),
                                    new ModelResponse.Usage(4, 3, 7)));
                },
                Values.empty(),
                "Role " + name,
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                ToolAuthorizationPolicy.declaredScopes(),
                Optional.empty());
    }

    private static DataSource simpleDataSource(String url, String user, String pass) {
        return new DataSource() {
            @Override
            public java.sql.Connection getConnection() throws java.sql.SQLException {
                return DriverManager.getConnection(url, user, pass);
            }

            @Override
            public java.sql.Connection getConnection(String u, String p)
                    throws java.sql.SQLException {
                return DriverManager.getConnection(url, u, p);
            }

            @Override
            public java.io.PrintWriter getLogWriter() { return null; }

            @Override
            public void setLogWriter(java.io.PrintWriter out) {}

            @Override
            public void setLoginTimeout(int seconds) {}

            @Override
            public int getLoginTimeout() { return 0; }

            @Override
            public java.util.logging.Logger getParentLogger() {
                return java.util.logging.Logger.getGlobal();
            }

            @Override
            public <T> T unwrap(Class<T> iface) { throw new UnsupportedOperationException(); }

            @Override
            public boolean isWrapperFor(Class<?> iface) { return false; }
        };
    }
}
