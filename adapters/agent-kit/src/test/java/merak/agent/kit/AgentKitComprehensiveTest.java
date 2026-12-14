package merak.agent.kit;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.agent.*;
import merak.agent.kit.hooks.AgentHook;
import merak.agent.kit.hooks.HookedAgentAdapters;
import merak.agent.kit.session.ContextCompactor;
import merak.agent.kit.session.SessionTreeStore;
import merak.agent.kit.skills.SkillRegistry;
import merak.agent.kit.topology.WorkflowBlueprintRegistry;
import merak.agent.kit.workspace.*;
import merak.agent.team.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Comprehensive unit, integration, boundary, and red-team security suite for Phase 3
 * {@code merak-adapter-agent-kit}.
 */
@Timeout(30)
class AgentKitComprehensiveTest {

    @Test
    void workspaceToolkitEndToEndCodingAgentAndRedTeamSandboxGuards(@TempDir Path dir)
            throws Exception {
        Path workspace = dir.resolve("repo");
        Path outside = dir.resolve("secret.txt");
        Files.writeString(outside, "TOP_SECRET", StandardCharsets.UTF_8);

        WorkspacePolicy policy =
                WorkspacePolicy.builder()
                        .commandTimeout(Duration.ofMillis(400))
                        .requireApprovalForShell(false)
                        .requireApprovalForWrite(false)
                        .build();
        LocalDirectorySandbox sandbox = new LocalDirectorySandbox(workspace, policy);

        // Red-team: path traversal, absolute path, and symlink escape must ALL be blocked!
        assertThrows(SecurityException.class, () -> sandbox.resolveJailed("../secret.txt"));
        assertThrows(SecurityException.class, () -> sandbox.resolveJailed("/etc/passwd"));
        Path link = workspace.resolve("escape-link");
        Files.createSymbolicLink(link, outside);
        assertThrows(SecurityException.class, () -> sandbox.resolveJailed("escape-link"));

        // Red-team: denied command substring & hard timeout kill
        assertThrows(
                SecurityException.class,
                () -> sandbox.exec("rm -rf /tmp/foo && rm -rf /", Duration.ofSeconds(1), 4096));
        WorkspaceSandbox.CommandResult timedOut =
                sandbox.exec("sleep 5", Duration.ofMillis(150), 4096);
        assertTrue(timedOut.timedOut());

        // DockerCommandSandbox hardened flags
        DockerCommandSandbox docker =
                new DockerCommandSandbox(workspace, policy, "alpine:3.20", "256m", "0.5", true, true);
        List<String> argv = docker.buildDockerCommand("echo ok");
        assertTrue(argv.contains("--network=none"));
        assertTrue(argv.contains("--read-only"));
        assertTrue(argv.contains("--memory=256m"));

        // Live MerakEngine coding Agent: write -> read -> glob -> grep -> edit -> bash
        ToolRegistry tools = new ToolRegistry();
        WorkspaceToolkit.registerAll(tools, sandbox, policy);

        AtomicInteger turn = new AtomicInteger(0);
        ModelClient codingModel =
                (req, ctx) -> {
                    int t = turn.incrementAndGet();
                    return switch (t) {
                        case 1 -> CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.CallTools(
                                                List.of(
                                                        new ToolCall(
                                                                "w1",
                                                                WorkspaceToolkit.FS_WRITE,
                                                                Values.copyOf(
                                                                        Map.of(
                                                                                "path",
                                                                                "src/App.java",
                                                                                "content",
                                                                                "class App { int x = 1; }\n"))))),
                                        new ModelResponse.Usage(5, 5, 10)));
                        case 2 -> CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.CallTools(
                                                List.of(
                                                        new ToolCall(
                                                                "e1",
                                                                WorkspaceToolkit.FS_EDIT,
                                                                Values.copyOf(
                                                                        Map.of(
                                                                                "path",
                                                                                "src/App.java",
                                                                                "oldText",
                                                                                "int x = 1;",
                                                                                "newText",
                                                                                "int x = 42;"))),
                                                        new ToolCall(
                                                                "g1",
                                                                WorkspaceToolkit.FS_GLOB,
                                                                Values.of("pattern", "**/*.java")),
                                                        new ToolCall(
                                                                "gr1",
                                                                WorkspaceToolkit.FS_GREP,
                                                                Values.of("pattern", "class App")))),
                                        new ModelResponse.Usage(5, 5, 10)));
                        case 3 -> CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.CallTools(
                                                List.of(
                                                        new ToolCall(
                                                                "r1",
                                                                WorkspaceToolkit.FS_READ,
                                                                Values.of("path", "src/App.java")),
                                                        new ToolCall(
                                                                "sh1",
                                                                WorkspaceToolkit.SHELL_BASH,
                                                                Values.of("command", "cat src/App.java")))),
                                        new ModelResponse.Usage(5, 5, 10)));
                        default -> CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.Finish(Values.of("status", "patched")),
                                        new ModelResponse.Usage(5, 5, 10)));
                    };
                };

        AgentDefinition def =
                new AgentDefinition(
                        new TaskReference("coder-model", "1"),
                        codingModel,
                        Values.empty(),
                        "Coding agent",
                        tools,
                        WorkspaceToolkit.ALL_TOOLS,
                        WorkspaceToolkit.ALL_SCOPES,
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        ToolAuthorizationPolicy.declaredScopes(),
                        Optional.empty());

        try (MerakEngine engine = MerakEngine.createAndStart()) {
            var res =
                    engine.submit(AgentJobs.job("coding-run", def, AgentInput.goal("update x to 42")))
                            .await();
            assertTrue(res.isSucceed(), () -> String.valueOf(res.cause()));
            assertEquals("patched", AgentResult.from(res.result()).output().require("status", String.class));
            assertEquals("class App { int x = 42; }\n", Files.readString(workspace.resolve("src/App.java")));
        }
    }

    @Test
    void sessionTreeJsonlPersistenceForkingAndContextCompactionPreserveSystemAndRawHistory(
            @TempDir Path dir) throws Exception {
        Path jsonl = dir.resolve("session.jsonl");
        SessionTreeStore tree = new SessionTreeStore(jsonl);
        var eSys = tree.appendMessage(new AgentMessage(AgentMessage.Source.SYSTEM, Values.of("instructions", "HOST_RULES")));
        var e1 = tree.appendMessage(new AgentMessage(AgentMessage.Source.USER, Values.of("msg", "turn-1")));
        var e2 = tree.appendMessage(new AgentMessage(AgentMessage.Source.ASSISTANT, Values.of("msg", "reply-1")));
        tree.appendCompaction("summary of turn-1", e2.entryId());
        var e3 = tree.appendMessage(new AgentMessage(AgentMessage.Source.USER, Values.of("msg", "turn-2")));

        // Active context keeps SYSTEM + compaction summary + turn-2 (3 messages)
        List<AgentMessage> active = tree.activeContext(e3.entryId());
        assertEquals(3, active.size());
        assertEquals(AgentMessage.Source.SYSTEM, active.get(0).source());
        assertEquals("HOST_RULES", active.get(0).content().require("instructions", String.class));

        // Branching (fork) back to e1 preserves raw tree and creates alternate lineage
        tree.fork(e1.entryId());
        var eAlt = tree.appendMessage(new AgentMessage(AgentMessage.Source.ASSISTANT, Values.of("msg", "alt-branch")));
        assertEquals(3, tree.lineage(eAlt.entryId()).size());
        assertEquals(5, tree.lineage(e3.entryId()).size()); // original branch untouched!

        // Reload from JSONL file preserves all entries losslessly
        SessionTreeStore reloaded = new SessionTreeStore(jsonl);
        assertEquals(tree.totalEntries(), reloaded.totalEntries());

        // ContextCompactor.wrap automatically compacts oversized contexts while keeping SYSTEM
        List<AgentMessage> captured = new ArrayList<>();
        ModelClient spy =
                (req, ctx) -> {
                    captured.addAll(req.context());
                    return CompletableFuture.completedStage(
                            new ModelResponse(
                                    new AgentAction.Finish(Values.of("ok", true)),
                                    new ModelResponse.Usage(2, 2, 0)));
                };
        ModelClient wrapped =
                ContextCompactor.wrap(spy, new SessionTreeStore(), ContextCompactor.deterministic(40), 3, 1);

        List<AgentMessage> bigCtx =
                List.of(
                        new AgentMessage(AgentMessage.Source.SYSTEM, Values.of("instructions", "HOST_RULES")),
                        new AgentMessage(AgentMessage.Source.USER, Values.of("m", "one")),
                        new AgentMessage(AgentMessage.Source.ASSISTANT, Values.of("m", "two")),
                        new AgentMessage(AgentMessage.Source.USER, Values.of("m", "three")));
        ModelRequest req =
                new ModelRequest(
                        new TaskReference("m", "1"),
                        Values.empty(),
                        "goal",
                        bigCtx,
                        List.of(),
                        1000,
                        100,
                        ConfigurationSchema.anyObject(),
                        new AgentUsage(0, 0, 0, 0, java.math.BigInteger.ZERO, java.math.BigInteger.ZERO, java.math.BigInteger.ZERO, java.math.BigInteger.ZERO, false),
                        10,
                        10,
                        Values.empty());
        wrapped.complete(req, null).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(3, captured.size()); // SYSTEM + summary + most recent 1
        assertEquals(AgentMessage.Source.SYSTEM, captured.get(0).source());
        assertTrue(captured.get(1).content().get("compactionSummary").isPresent());
    }

    @Test
    void skillsHooksAndModelSelectedWorkflowBlueprintsWorkEndToEnd(@TempDir Path dir)
            throws Exception {
        // 1. Skills directory progressive disclosure
        Path skillDir = dir.resolve("skills/deploy-check");
        Files.createDirectories(skillDir);
        Files.writeString(
                skillDir.resolve("SKILL.md"),
                "---\nname: deploy-check\ndescription: Pre-release safety checklist\n---\n# Checklist\n1. Verify tests\n",
                StandardCharsets.UTF_8);
        SkillRegistry skills = new SkillRegistry().scanDirectory(dir.resolve("skills"));
        assertTrue(skills.catalogPrompt().contains("deploy-check: Pre-release safety checklist"));
        ToolRegistry skillTools = new ToolRegistry();
        skills.registerLoadTool(skillTools);
        Values loaded =
                skillTools
                        .resolve(SkillRegistry.SKILL_LOAD)
                        .client()
                        .invoke(new ToolCall("s1", SkillRegistry.SKILL_LOAD, Values.of("name", "deploy-check")), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertTrue(loaded.require("body", String.class).contains("Verify tests"));

        // 2. Hooks can audit and DENY dangerous calls
        List<String> audit = new ArrayList<>();
        AgentHook guardHook =
                new AgentHook() {
                    @Override
                    public HookOutcome beforeTool(ToolCall call, AgentCallContext context) {
                        audit.add("before:" + call.id());
                        if ("forbidden".equals(call.arguments().get("op").orElse(""))) {
                            return HookOutcome.deny("blocked-by-policy-hook");
                        }
                        return HookOutcome.allow();
                    }

                    @Override
                    public void afterTool(ToolCall call, Values result, AgentCallContext context) {
                        audit.add("after:" + call.id());
                    }
                };
        ToolClient hooked =
                HookedAgentAdapters.wrapTool(
                        (call, ctx) -> CompletableFuture.completedStage(Values.of("ok", true)),
                        List.of(guardHook));
        assertTrue(
                hooked.invoke(new ToolCall("ok1", SkillRegistry.SKILL_LOAD, Values.of("op", "read")), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .require("ok", Boolean.class));
        assertThrows(
                ExecutionException.class,
                () ->
                        hooked.invoke(new ToolCall("bad1", SkillRegistry.SKILL_LOAD, Values.of("op", "forbidden")), null)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertEquals(List.of("before:ok1", "after:ok1", "before:bad1"), audit);

        // 3. Model-selected workflow blueprints (PARALLEL_EXPLORE_MERGE + CODE_TEST_FIX)
        AgentDefinition workerDef =
                new AgentDefinition(
                        new TaskReference("bp-worker", "1"),
                        (r, c) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("res", "done:" + r.goal())),
                                                new ModelResponse.Usage(5, 5, 10))),
                        Values.empty(),
                        "worker",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        ToolAuthorizationPolicy.declaredScopes(),
                        Optional.empty());
        AgentTeamPolicy teamPolicy =
                AgentTeamPolicy.builder()
                        .addRole(AgentRoleTemplate.of("explorer", "Explores", workerDef))
                        .addRole(AgentRoleTemplate.of("merger", "Merges", workerDef))
                        .addRole(AgentRoleTemplate.of("coder", "Codes", workerDef))
                        .addRole(AgentRoleTemplate.of("tester", "Tests", workerDef))
                        .build();
        DynamicTeamCoordinator coord =
                new DynamicTeamCoordinator(
                        teamPolicy,
                        new TeamBudgetLedger(20_000L, 1_000_000L, 200, 100),
                        new PeerMailbox(teamPolicy));

        try (MerakEngine engine = MerakEngine.createAndStart()) {
            TeamTopologySpec exploreSpec =
                    WorkflowBlueprintRegistry.buildSpec(
                            "exp-1",
                            WorkflowBlueprintRegistry.BlueprintKind.PARALLEL_EXPLORE_MERGE,
                            Values.of("branches", List.of("option-A", "option-B")));
            var expRes = coord.execute(engine, "root", exploreSpec, 0, Duration.ofSeconds(15));
            assertTrue(expRes.succeed());
            assertTrue(expRes.memberOutputs().containsKey("merge"));

            TeamTopologySpec codeFixSpec =
                    WorkflowBlueprintRegistry.buildSpec(
                            "ctf-1",
                            WorkflowBlueprintRegistry.BlueprintKind.CODE_TEST_FIX,
                            Values.copyOf(Map.of("goal", "implement feature", "rounds", 2)));
            var ctfRes = coord.execute(engine, "root", codeFixSpec, 0, Duration.ofSeconds(15));
            assertTrue(ctfRes.succeed());
            assertTrue(ctfRes.memberOutputs().containsKey("test_r2"));

            // Also cover PLAN_AND_EXECUTE + registerBlueprintTool + wrapModel hook ALLOW/DENY
            AgentTeamPolicy p2 =
                    AgentTeamPolicy.builder()
                            .addRole(AgentRoleTemplate.of("planner", "Plans", workerDef))
                            .addRole(AgentRoleTemplate.of("executor", "Executes", workerDef))
                            .build();
            DynamicTeamCoordinator coord2 =
                    new DynamicTeamCoordinator(
                            p2, new TeamBudgetLedger(10_000L, 1_000_000L, 100, 50), new PeerMailbox(p2));
            ToolRegistry bpReg = new ToolRegistry();
            WorkflowBlueprintRegistry.registerBlueprintTool(bpReg, engine, coord2);
            Values bpOut =
                    bpReg.resolve(WorkflowBlueprintRegistry.TOOL_SELECT_TOPOLOGY)
                            .client()
                            .invoke(
                                    new ToolCall(
                                            "bp1",
                                            WorkflowBlueprintRegistry.TOOL_SELECT_TOPOLOGY,
                                            Values.copyOf(
                                                    Map.of(
                                                            "topologyId",
                                                            "pe-1",
                                                            "blueprint",
                                                            "PLAN_AND_EXECUTE",
                                                            "goal",
                                                            "ship it"))),
                                    null)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertEquals("PLAN_AND_EXECUTE", bpOut.require("blueprint", String.class));

            // wrapModel hook: ALLOW then DENY
            AgentHook modelHook =
                    new AgentHook() {
                        @Override
                        public HookOutcome beforeTurn(ModelRequest req, AgentCallContext ctx) {
                            return "blocked".equals(req.goal())
                                    ? HookOutcome.deny("denied-goal")
                                    : HookOutcome.allow();
                        }
                    };
            ModelClient hookedModel =
                    HookedAgentAdapters.wrapModel(
                            (r, c) ->
                                    CompletableFuture.completedStage(
                                            new ModelResponse(
                                                    new AgentAction.Finish(Values.of("ok", true)),
                                                    new ModelResponse.Usage(1, 1, 0))),
                            List.of(modelHook));
            var dummyUsage =
                    new AgentUsage(
                            0,
                            0,
                            0,
                            0,
                            java.math.BigInteger.ZERO,
                            java.math.BigInteger.ZERO,
                            java.math.BigInteger.ZERO,
                            java.math.BigInteger.ZERO,
                            false);
            var okReq =
                    new ModelRequest(
                            new TaskReference("m", "1"),
                            Values.empty(),
                            "allowed",
                            List.of(),
                            List.of(),
                            100,
                            10,
                            ConfigurationSchema.anyObject(),
                            dummyUsage,
                            5,
                            5,
                            Values.empty());
            var badReq =
                    new ModelRequest(
                            new TaskReference("m", "1"),
                            Values.empty(),
                            "blocked",
                            List.of(),
                            List.of(),
                            100,
                            10,
                            ConfigurationSchema.anyObject(),
                            dummyUsage,
                            5,
                            5,
                            Values.empty());
            assertNotNull(hookedModel.complete(okReq, null).toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertThrows(
                    ExecutionException.class,
                    () -> hookedModel.complete(badReq, null).toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertNotNull(WorkspacePolicy.defaults());
        }
    }
}
