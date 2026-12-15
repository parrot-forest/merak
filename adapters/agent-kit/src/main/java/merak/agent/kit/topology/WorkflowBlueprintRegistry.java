package merak.agent.kit.topology;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import merak.MerakEngine;
import merak.agent.*;
import merak.agent.team.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Model-selectable dynamic execution topology blueprints ({@code plan-and-execute},
 * {@code parallel-explore-merge}, {@code code-test-fix}).
 *
 * <p>Allows a coordinator model to decide at runtime which execution topology fits the task while
 * compiling into Merak's audited {@link TeamTopologySpec} &amp; {@link DynamicTeamCoordinator}
 * budget/security envelope.
 */
public final class WorkflowBlueprintRegistry {
    public static final TaskReference TOOL_SELECT_TOPOLOGY =
            new TaskReference("workflow.select_topology", "1");

    public enum BlueprintKind {
        PLAN_AND_EXECUTE,
        PARALLEL_EXPLORE_MERGE,
        CODE_TEST_FIX
    }

    private WorkflowBlueprintRegistry() {}

    public static TeamTopologySpec buildSpec(
            String topologyId, BlueprintKind kind, Values parameters) {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(parameters, "parameters");
        return switch (kind) {
            case PLAN_AND_EXECUTE -> {
                String goal = parameters.require("goal", String.class);
                String plannerRole = (String) parameters.get("plannerRole").orElse("planner");
                String executorRole = (String) parameters.get("executorRole").orElse("executor");
                long perTokens = positiveLongArg(parameters, "budgetTokensPerNode", 1000L);
                yield new TeamTopologySpec(
                        topologyId,
                        TeamTopologySpec.Pattern.SEQUENTIAL_HANDOFF,
                        List.of(
                                TeamTopologySpec.MemberNode.of(
                                        "plan", plannerRole, "Plan: " + goal, List.of(), perTokens),
                                TeamTopologySpec.MemberNode.of(
                                        "execute",
                                        executorRole,
                                        "Execute plan for: " + goal,
                                        List.of("plan"),
                                        perTokens)));
            }
            case PARALLEL_EXPLORE_MERGE -> {
                @SuppressWarnings("unchecked")
                List<String> branches = (List<String>) parameters.require("branches", List.class);
                if (branches.isEmpty() || branches.size() > 16) {
                    throw new IllegalArgumentException("branches must contain 1..16 items");
                }
                for (Object b : branches) {
                    if (!(b instanceof String s) || s.isBlank()) {
                        throw new IllegalArgumentException("Each branch must be a non-blank string");
                    }
                }
                String explorerRole = (String) parameters.get("explorerRole").orElse("explorer");
                String mergerRole = (String) parameters.get("mergerRole").orElse("merger");
                long perTokens = positiveLongArg(parameters, "budgetTokensPerNode", 1000L);
                List<TeamTopologySpec.MemberNode> nodes = new ArrayList<>();
                List<String> deps = new ArrayList<>();
                for (int i = 0; i < branches.size(); i++) {
                    String alias = "branch_" + (i + 1);
                    deps.add(alias);
                    nodes.add(
                            TeamTopologySpec.MemberNode.of(
                                    alias, explorerRole, branches.get(i), List.of(), perTokens));
                }
                nodes.add(
                        TeamTopologySpec.MemberNode.of(
                                "merge", mergerRole, "Synthesize branch results", deps, perTokens));
                yield new TeamTopologySpec(
                        topologyId, TeamTopologySpec.Pattern.PARALLEL_FANOUT_JOIN, nodes);
            }
            case CODE_TEST_FIX -> {
                String goal = parameters.require("goal", String.class);
                String coderRole = (String) parameters.get("coderRole").orElse("coder");
                String testerRole = (String) parameters.get("testerRole").orElse("tester");
                int rounds = Math.max(1, Math.min(5, intArg(parameters, "rounds", 2)));
                long perTokens = positiveLongArg(parameters, "budgetTokensPerNode", 1000L);
                List<TeamTopologySpec.MemberNode> nodes = new ArrayList<>();
                String prevTester = null;
                for (int r = 1; r <= rounds; r++) {
                    String cAlias = "code_r" + r;
                    String tAlias = "test_r" + r;
                    nodes.add(
                            new TeamTopologySpec.MemberNode(
                                    cAlias,
                                    coderRole,
                                    r == 1 ? goal : "Fix failing tests from round " + (r - 1),
                                    prevTester == null ? List.of() : List.of(prevTester),
                                    r > 1,
                                    topologyId + "_coder",
                                    perTokens,
                                    50_000L,
                                    16,
                                    8));
                    nodes.add(
                            TeamTopologySpec.MemberNode.of(
                                    tAlias,
                                    testerRole,
                                    "Verify code round " + r,
                                    List.of(cAlias),
                                    perTokens));
                    prevTester = tAlias;
                }
                yield new TeamTopologySpec(
                        topologyId, TeamTopologySpec.Pattern.ITERATIVE_REVIEW_LOOP, nodes);
            }
        };
    }

    /** Registers {@code workflow.select_topology@1} into {@link ToolRegistry} so a model chooses its own workflow topology. */
    public static void registerBlueprintTool(
            ToolRegistry registry, MerakEngine engine, DynamicTeamCoordinator coordinator) {
        registerBlueprintTool(registry, engine, coordinator, "parent", 0);
    }

    /**
     * Registers {@code workflow.select_topology@1} bound to an explicit host-authenticated parent
     * session and current delegation depth.
     */
    public static void registerBlueprintTool(
            ToolRegistry registry,
            MerakEngine engine,
            DynamicTeamCoordinator coordinator,
            String parentSession,
            int currentDepth) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(coordinator, "coordinator");
        String effectiveParent =
                parentSession == null || parentSession.isBlank() ? "parent" : parentSession;
        if (currentDepth < 0) {
            throw new IllegalArgumentException("currentDepth must be >= 0");
        }
        registry.register(
                new ToolDescriptor(
                        TOOL_SELECT_TOPOLOGY,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.NONE,
                        Duration.ofMinutes(2),
                        "workflow",
                        2,
                        0L,
                        Set.of("workflow.topology"),
                        coordinator.policy().requireApprovalOnSpawn(),
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    Values args = call.arguments();
                    String id =
                            (String)
                                    args.get("topologyId")
                                            .orElseGet(
                                                    () ->
                                                            "bp-"
                                                                    + (ctx == null
                                                                            ? call.id()
                                                                            : Math.abs(
                                                                                    ctx.operationKey()
                                                                                            .hashCode())));
                    BlueprintKind kind = BlueprintKind.valueOf(args.require("blueprint", String.class));
                    TeamTopologySpec spec = buildSpec(id, kind, args);
                    DynamicTeamCoordinator.TeamExecutionResult res =
                            coordinator.execute(
                                    engine, effectiveParent, spec, currentDepth, Duration.ofMinutes(2));
                    if (!res.succeed()) {
                        return CompletableFuture.failedStage(
                                res.cause() != null ? res.cause() : new IllegalStateException("Topology failed"));
                    }
                    Map<String, Object> members = new LinkedHashMap<>();
                    res.memberOutputs().forEach((k, v) -> members.put(k, v.asMap()));
                    return CompletableFuture.completedStage(
                            Values.copyOf(Map.of("topologyId", id, "blueprint", kind.name(), "members", members)));
                });
    }

    private static long positiveLongArg(Values v, String key, long def) {
        Object raw = v.get(key).orElse(null);
        long val = raw instanceof Number n ? n.longValue() : def;
        if (val <= 0) {
            throw new IllegalArgumentException(key + " must be positive: " + val);
        }
        return val;
    }

    private static int intArg(Values v, String key, int def) {
        Object raw = v.get(key).orElse(null);
        return raw instanceof Number n ? n.intValue() : def;
    }
}
