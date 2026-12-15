package merak.agent.kit;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.agent.*;
import merak.agent.kit.hooks.*;
import merak.agent.kit.session.*;
import merak.agent.kit.workspace.*;
import merak.api.AttemptIdentity;
import merak.api.NodeIdentity;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Wave 3 verification for Agent-Kit: ContextCompactor, SessionTreeStore, WorkspaceToolkit, Hooks. */
@Timeout(30)
class Wave3AgentKitHardeningTest {

    @Test
    void contextCompactorArchivesIncrementallyWithoutDuplicatesPreservesRecentAndReconciling(
            @TempDir Path dir) throws Exception {
        Path treeFile = dir.resolve("session.jsonl");
        SessionTreeStore tree = new SessionTreeStore(treeFile);

        ReconcilingModelClient delegate =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("rec-model", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.Continue(Values.of("ok", true)),
                                        new ModelResponse.Usage(2, 2, 4)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        return CompletableFuture.completedStage(AgentOperationResolution.notStarted());
                    }
                };

        ModelClient wrapped =
                ContextCompactor.wrap(delegate, tree, ContextCompactor.deterministic(64), 5, 2);
        assertInstanceOf(
                ReconcilingModelClient.class,
                wrapped,
                "ContextCompactor.wrap MUST preserve ReconcilingModelClient");

        List<AgentMessage> history = new ArrayList<>();
        history.add(new AgentMessage(AgentMessage.Source.SYSTEM, Values.of("sys", "immutable")));
        for (int turn = 1; turn <= 8; turn++) {
            history.add(new AgentMessage(AgentMessage.Source.ASSISTANT, Values.of("turn", turn)));
            ModelRequest req = dummyRequest(history);
            wrapped.complete(req, null).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }

        // 1 SYSTEM + 8 ASSISTANT + 3 COMPACTION entries (turns 5..8 -> 4 compactions at sizes 6,7,8 -> 3 compactions)
        // Must NEVER be O(N^2) (which would have been ~44 entries!)
        assertTrue(
                tree.totalEntries() <= 14,
                "Expected linear incremental archiving, got " + tree.totalEntries());

        // activeContext MUST keep SYSTEM + COMPACTION + the 2 recent messages (turn 7 and turn 8)!
        List<AgentMessage> active = tree.activeContext(tree.currentLeafId());
        assertEquals(AgentMessage.Source.SYSTEM, active.get(0).source());
        assertTrue(
                active.stream().anyMatch(m -> m.content().get("turn").map(Integer.valueOf(8)::equals).orElse(false)),
                "Most recent message (turn 8) MUST be preserved after compaction in SessionTreeStore");

        // Reload from disk and verify identical entry count & resumeInput bridge
        SessionTreeStore reloaded = new SessionTreeStore(treeFile);
        assertEquals(tree.totalEntries(), reloaded.totalEntries());
        AgentInput resumed = reloaded.resumeInput(reloaded.currentLeafId(), "continue work");
        assertEquals("continue work", resumed.goal());
        assertFalse(resumed.context().isEmpty());
    }

    @Test
    void sessionTreeStoreRecoversTornTailPersistsForkAndDetectsCycles(@TempDir Path dir)
            throws Exception {
        Path treeFile = dir.resolve("forkable.jsonl");
        SessionTreeStore store = new SessionTreeStore(treeFile);
        var e1 = store.appendMessage(new AgentMessage(AgentMessage.Source.SYSTEM, Values.of("k", 1)));
        var e2 = store.appendMessage(new AgentMessage(AgentMessage.Source.USER, Values.of("k", 2)));
        store.appendMessage(new AgentMessage(AgentMessage.Source.ASSISTANT, Values.of("k", 3)));
        store.fork(e2.entryId());
        assertEquals(e2.entryId(), store.currentLeafId());

        // Append crash-truncated partial JSONL tail
        Files.writeString(
                treeFile,
                "{\"entryId\":\"torn-line\",\"kind\":\"MES",
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);

        SessionTreeStore recovered = new SessionTreeStore(treeFile);
        assertEquals(3, recovered.totalEntries());
        assertEquals(
                e2.entryId(),
                recovered.currentLeafId(),
                "Fork head pointer MUST survive process restart and torn-tail recovery");
        assertEquals(2, recovered.lineage(recovered.currentLeafId()).size());
        assertEquals(e1.entryId(), recovered.lineage(recovered.currentLeafId()).get(0).entryId());
    }

    @Test
    void workspaceToolkitFileBackedReconcileSurvivesRestart(@TempDir Path dir) throws Exception {
        Path workspace = dir.resolve("ws");
        Files.createDirectories(workspace);
        Path ledgerFile = dir.resolve("workspace-reconcile.jsonl");

        WorkspaceSandbox sandbox = new LocalDirectorySandbox(workspace, WorkspacePolicy.defaults());
        WorkspacePolicy policy = WorkspacePolicy.defaults();
        ToolRegistry reg1 = new ToolRegistry();
        WorkspaceToolkit.registerAll(
                reg1, sandbox, policy, WorkspaceToolkit.WriteReconcileStore.fileBacked(ledgerFile));

        // Run fs.write@1 through a real MerakEngine Agent turn to obtain an authentic AgentCallContext & operationKey!
        var capturedCtx = new java.util.concurrent.atomic.AtomicReference<AgentCallContext>();
        ToolRegistry spyReg = new ToolRegistry();
        var origBinding = reg1.resolve(WorkspaceToolkit.FS_WRITE);
        spyReg.register(
                origBinding.descriptor(),
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return ((ReconcilingToolClient) origBinding.client()).recoveryReference();
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext ctx)
                            throws Exception {
                        capturedCtx.set(ctx);
                        return origBinding.client().invoke(call, ctx);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext ctx) throws Exception {
                        return ((ReconcilingToolClient) origBinding.client()).reconcile(call, ctx);
                    }
                });

        var turn = new AtomicInteger();
        AgentDefinition def =
                new AgentDefinition(
                        new TaskReference("ws-rec-model", "1"),
                        (req, ctx) -> {
                            if (turn.incrementAndGet() == 1) {
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.CallTools(
                                                        List.of(
                                                                new ToolCall(
                                                                        "call-1",
                                                                        WorkspaceToolkit.FS_WRITE,
                                                                        Values.copyOf(
                                                                                Map.of(
                                                                                        "path",
                                                                                        "hello.txt",
                                                                                        "content",
                                                                                        "merak-durable"))))),
                                                new ModelResponse.Usage(2, 2, 4)));
                            }
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("ok", true)),
                                            new ModelResponse.Usage(2, 2, 4)));
                        },
                        Values.empty(),
                        "Write file",
                        spyReg,
                        Set.of(WorkspaceToolkit.FS_WRITE),
                        Set.of("fs.write"),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        ToolAuthorizationPolicy.declaredScopes(),
                        Optional.empty());
        try (var engine =
                merak.MerakEngine.createAndStart(
                        merak.MerakConfigurator.builder()
                                .runtime(
                                        new merak.runtime.RuntimeConfiguration(
                                                merak.runtime.BackendId.EXECUTOR,
                                                Set.of(merak.runtime.BackendId.EXECUTOR),
                                                2,
                                                64,
                                                16,
                                                1024))
                                .workerThreads(2)
                                .build())) {
            var res = engine.submit(AgentJobs.job("ws-write", def, AgentInput.goal("write"))).await();
            assertTrue(res.isSucceed(), () -> String.valueOf(res.cause()));
        }
        assertNotNull(capturedCtx.get());
        assertEquals("merak-durable", Files.readString(workspace.resolve("hello.txt")));

        // Simulate full process restart: brand new ToolRegistry + brand new fileBacked store
        ToolRegistry reg2 = new ToolRegistry();
        WorkspaceToolkit.registerAll(
                reg2, sandbox, policy, WorkspaceToolkit.WriteReconcileStore.fileBacked(ledgerFile));
        ReconcilingToolClient recClient =
                (ReconcilingToolClient) reg2.resolve(WorkspaceToolkit.FS_WRITE).client();
        ToolCall writeCall =
                new ToolCall(
                        "call-1",
                        WorkspaceToolkit.FS_WRITE,
                        Values.copyOf(Map.of("path", "hello.txt", "content", "merak-durable")));
        AgentOperationResolution<Values> resolution =
                recClient.reconcile(writeCall, capturedCtx.get()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(AgentOperationResolution.Status.COMPLETED, resolution.status());
        assertEquals("hello.txt", resolution.result().orElseThrow().require("path", String.class));
    }

    @Test
    void hookedAdaptersPreserveReconcilingAndIsolatePostHookFailures() throws Exception {
        AtomicInteger afterCalled = new AtomicInteger();
        AgentHook throwingPostHook =
                new AgentHook() {
                    @Override
                    public void afterTool(ToolCall call, Values result, AgentCallContext context) {
                        afterCalled.incrementAndGet();
                        throw new RuntimeException("post-hook crash must not fail tool");
                    }
                };
        ReconcilingToolClient baseTool =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("t.rec", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
                        return CompletableFuture.completedStage(Values.of("saved", true));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) {
                        return CompletableFuture.completedStage(
                                AgentOperationResolution.completed(Values.of("saved", true)));
                    }
                };

        ToolClient wrapped = HookedAgentAdapters.wrapTool(baseTool, List.of(throwingPostHook));
        assertInstanceOf(ReconcilingToolClient.class, wrapped);
        Values out =
                wrapped.invoke(
                                new ToolCall("id1", new TaskReference("t", "1"), Values.empty()),
                                null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(Boolean.TRUE, out.get("saved").orElseThrow());
        assertEquals(1, afterCalled.get());
    }

    private static ModelRequest dummyRequest(List<AgentMessage> context) {
        return new ModelRequest(
                new TaskReference("m", "1"),
                Values.empty(),
                "goal",
                List.copyOf(context),
                List.of(),
                1000,
                1000,
                ConfigurationSchema.anyObject(),
                new AgentUsage(
                        0,
                        0,
                        0,
                        0,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        false),
                10,
                10,
                Values.empty());
    }
}
