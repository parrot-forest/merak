package merak.agent.team;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;

/**
 * Dynamic multi-agent team compiler and coordinator.
 *
 * <p>Compiles a runtime {@link TeamTopologySpec} proposed by a coordinator Agent (or host) into a
 * single Merak {@link ActorAgentGraph} of durable/resumable named Agent subgraphs, enforcing:
 * <ul>
 *   <li>Strict role template whitelisting and anti-escalation ceilings ({@link AgentTeamPolicy})</li>
 *   <li>Delegation depth and team size hard bounds</li>
 *   <li>Atomic parent-child {@link BudgetSlice} pre-reservation and settlement ({@link TeamBudgetLedger})</li>
 *   <li>Structured handoff of predecessor outputs and ACL-checked {@link PeerMailbox} messaging</li>
 *   <li>Iterative author↔reviewer loops using {@link AgentSessionOptions#resume(String)}</li>
 * </ul>
 */
public final class DynamicTeamCoordinator {
    public static final TaskReference TOOL_SPAWN_TOPOLOGY =
            new TaskReference("team.spawn_topology", "1");
    public static final TaskReference TOOL_PEER_SEND = new TaskReference("peer.send", "1");
    public static final TaskReference TOOL_PEER_POLL = new TaskReference("peer.poll", "1");

    public record TeamExecutionResult(
            String topologyId,
            boolean succeed,
            Map<String, Values> memberOutputs,
            Map<String, AgentUsage> memberUsage,
            TeamBudgetLedger.Snapshot budgetSnapshot,
            List<PeerMailbox.PeerMessage> peerHistory,
            Throwable cause) {}

    private final AgentTeamPolicy policy;
    private final TeamBudgetLedger budgetLedger;
    private final PeerMailbox peerMailbox;
    private final AtomicInteger totalSpawned = new AtomicInteger(0);
    private final Map<String, AtomicInteger> roleSpawnCounts = new ConcurrentHashMap<>();

    public DynamicTeamCoordinator(
            AgentTeamPolicy policy, TeamBudgetLedger budgetLedger, PeerMailbox peerMailbox) {
        this.policy = Objects.requireNonNull(policy, "policy");
        this.budgetLedger = Objects.requireNonNull(budgetLedger, "budgetLedger");
        this.peerMailbox = Objects.requireNonNull(peerMailbox, "peerMailbox");
    }

    public AgentTeamPolicy policy() {
        return policy;
    }

    public TeamBudgetLedger budgetLedger() {
        return budgetLedger;
    }

    public PeerMailbox peerMailbox() {
        return peerMailbox;
    }

    /**
     * Compiles and executes a dynamic multi-agent {@link TeamTopologySpec} on the given
     * {@link MerakEngine} at the specified delegation depth, atomically reserving and settling
     * {@link BudgetSlice}s for every member.
     */
    public TeamExecutionResult execute(
            MerakEngine engine,
            String parentSession,
            TeamTopologySpec spec,
            int currentDepth,
            Duration timeout)
            throws Exception {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(spec, "spec");
        if (currentDepth + 1 > policy.maxDelegationDepth()) {
            throw new SecurityException(
                    "Delegation depth limit exceeded: "
                            + (currentDepth + 1)
                            + " > "
                            + policy.maxDelegationDepth());
        }
        if (spec.members().size() > policy.maxTotalSubAgents()) {
            throw new SecurityException(
                    "Topology member count exceeds maxTotalSubAgents: "
                            + spec.members().size()
                            + " > "
                            + policy.maxTotalSubAgents());
        }

        // 1. Validate roles, quotas, and atomically reserve BudgetSlices (rollback on any failure)
        Map<String, BudgetSlice> reservedSlices = new LinkedHashMap<>();
        Map<String, String> sessionNames = new LinkedHashMap<>();
        Map<String, Integer> pendingRoleCounts = new LinkedHashMap<>();
        int count = spec.members().size();
        if (totalSpawned.get() + count > policy.maxTotalSubAgents()) {
            throw new SecurityException(
                    "Cumulative spawned sub-agents exceed maxTotalSubAgents: "
                            + policy.maxTotalSubAgents());
        }

        try {
            for (TeamTopologySpec.MemberNode member : spec.members()) {
                AgentRoleTemplate role = policy.requireRole(member.roleId());
                int priorRoleCount =
                        roleSpawnCounts
                                .computeIfAbsent(role.roleId(), k -> new AtomicInteger(0))
                                .get();
                int nextRoleCount = pendingRoleCounts.merge(role.roleId(), 1, Integer::sum);
                if (priorRoleCount + nextRoleCount > role.maxInstancesPerRun()) {
                    throw new SecurityException(
                            "Role '"
                                    + role.roleId()
                                    + "' exceeds maxInstancesPerRun="
                                    + role.maxInstancesPerRun());
                }

                String sessionName =
                        member.explicitSessionName() != null
                                ? member.explicitSessionName()
                                : sanitizeSessionName(
                                        spec.topologyId() + "." + member.alias());
                BudgetSlice slice =
                        budgetLedger.allocate(
                                parentSession,
                                sessionName,
                                member.budgetTokens(),
                                member.budgetCostMicros(),
                                member.budgetToolCalls(),
                                member.budgetTurns());
                reservedSlices.put(member.alias(), slice);
                sessionNames.put(member.alias(), sessionName);
            }
        } catch (RuntimeException err) {
            // Rollback all slices reserved so far
            for (BudgetSlice slice : reservedSlices.values()) {
                budgetLedger.settle(slice.sliceId(), 0L, 0L, 0, 0);
            }
            throw err;
        }

        totalSpawned.addAndGet(count);
        pendingRoleCounts.forEach(
                (r, delta) -> roleSpawnCounts.get(r).addAndGet(delta));

        // 2. Compile dynamic topology into a Merak ActorAgentGraph of durable/resumable named agents
        ActorAgentGraph.Builder builder = ActorAgentGraph.builder();
        for (TeamTopologySpec.MemberNode member : spec.members()) {
            AgentRoleTemplate role = policy.requireRole(member.roleId());
            BudgetSlice slice = reservedSlices.get(member.alias());
            String sessionName = sessionNames.get(member.alias());
            AgentDefinition clampedDef = clampDefinition(role.definition(), slice);
            AgentSessionOptions opts =
                    member.resumeExisting()
                            ? AgentSessionOptions.resume(sessionName)
                            : AgentSessionOptions.durable(sessionName);

            FanOutDefinition fanOut =
                    new FanOutDefinition(
                            "team_" + member.alias(),
                            AgentJobs.graph(clampedDef, opts)
                                    .withOutputMapping(
                                            Map.of(
                                                    "agent",
                                                    ValueBinding.required(
                                                            ValueReference.result(
                                                                    "agent.result", "agent")))),
                            new FanOutLimits(
                                    1,
                                    Math.max(2, policy.maxConcurrentSubAgents()),
                                    16,
                                    1,
                                    131_072,
                                    131_072),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            FanOutDefinition.ResultMode.SINGLE_CHILD);

            builder.fanOutNode(
                    member.alias(),
                    member.dependsOn(),
                    fanOut,
                    () ->
                            context -> {
                                List<AgentMessage> handoffMessages = new ArrayList<>();
                                if (!member.dependsOn().isEmpty()) {
                                    Map<String, Object> upstream = new LinkedHashMap<>();
                                    for (String dep : member.dependsOn()) {
                                        AgentResult depResult = AgentResult.from(context.input(dep));
                                        upstream.put(dep, depResult.output().asMap());
                                    }
                                    handoffMessages.add(
                                            new AgentMessage(
                                                    AgentMessage.Source.USER,
                                                    Values.of("upstream", upstream)));
                                }
                                // Deliver any unread structured peer messages to this role/alias
                                List<PeerMailbox.PeerMessage> peerMsgs = new ArrayList<>();
                                peerMsgs.addAll(peerMailbox.poll(member.alias()));
                                if (!member.alias().equals(member.roleId())) {
                                    peerMsgs.addAll(peerMailbox.poll(member.roleId()));
                                }
                                if (!peerMsgs.isEmpty()) {
                                    List<Map<String, Object>> peerList =
                                            peerMsgs.stream()
                                                    .map(
                                                            pm ->
                                                                    Map.<String, Object>of(
                                                                            "from",
                                                                            pm.fromAgent(),
                                                                            "topic",
                                                                            pm.topic(),
                                                                            "payload",
                                                                            pm.payload().asMap()))
                                                    .toList();
                                    handoffMessages.add(
                                            new AgentMessage(
                                                    AgentMessage.Source.USER,
                                                    Values.of("peerMessages", peerList)));
                                }
                                AgentInput input = new AgentInput(member.goal(), handoffMessages);
                                context.requestFanOut(
                                        new FanOutRequest(
                                                fanOut.name(),
                                                List.of(
                                                        new FanOutItem(
                                                                "agent",
                                                                Values.of(
                                                                        "agentInput",
                                                                        input.toValues()
                                                                                .asMap())))));
                            });
        }

        // Terminal aggregator node collects all leaf/member outputs cleanly
        List<String> allAliases = spec.members().stream().map(TeamTopologySpec.MemberNode::alias).toList();
        builder.node(
                "team.aggregate",
                allAliases,
                () ->
                        context -> {
                            Map<String, Object> outputs = new LinkedHashMap<>();
                            for (String alias : allAliases) {
                                outputs.put(
                                        alias,
                                        AgentResult.from(context.input(alias)).output().asMap());
                            }
                            context.setResult("members", outputs);
                        });

        ActorAgentGraph teamGraph = builder.build();
        JobHandle handle =
                engine.submit(
                        MerakJob.of("team." + spec.topologyId(), teamGraph)
                                .withTimeout(timeout == null ? Duration.ofMinutes(2) : timeout));
        MerakJobResult jobResult = handle.await();

        // 3. Settle every BudgetSlice (returning unused tokens/cost back to parent ledger!)
        Map<String, AgentUsage> usageByAlias = new LinkedHashMap<>();
        for (TeamTopologySpec.MemberNode member : spec.members()) {
            String sessionName = sessionNames.get(member.alias());
            BudgetSlice slice = reservedSlices.get(member.alias());
            Optional<AgentUsage> usage = AgentEvent.latestUsage(handle, sessionName);
            if (usage.isPresent()) {
                AgentUsage u = usage.get();
                usageByAlias.put(member.alias(), u);
                budgetLedger.settle(
                        slice.sliceId(),
                        u.spentTokens().longValueExact(),
                        u.spentEstimatedCostMicros().longValueExact(),
                        u.toolCalls(),
                        u.modelCalls());
            } else {
                budgetLedger.settle(slice.sliceId(), 0L, 0L, 0, 0);
            }
        }

        Map<String, Values> memberOutputs = new LinkedHashMap<>();
        if (jobResult.isSucceed()) {
            @SuppressWarnings("unchecked")
            Map<String, Map<String, Object>> raw =
                    (Map<String, Map<String, Object>>)
                            jobResult.result().get("members").orElse(Map.of());
            raw.forEach((k, v) -> memberOutputs.put(k, Values.copyOf(v)));
        }
        return new TeamExecutionResult(
                spec.topologyId(),
                jobResult.isSucceed(),
                Collections.unmodifiableMap(memberOutputs),
                Collections.unmodifiableMap(usageByAlias),
                budgetLedger.snapshot(),
                peerMailbox.history(),
                jobResult.cause());
    }

    /**
     * Runs an iterative Author ↔ Reviewer workflow in a single Merak run where each revision round
     * reopens the Author's durable named session via {@link AgentSessionOptions#resume(String)},
     * preserving full prior memory while keeping Reviewer independent.
     */
    public TeamExecutionResult runIterativeReview(
            MerakEngine engine,
            String parentSession,
            String authorRoleId,
            String reviewerRoleId,
            String initialGoal,
            int maxRounds,
            long perMemberTokens)
            throws Exception {
        if (maxRounds < 1 || maxRounds > 10) {
            throw new IllegalArgumentException("maxRounds must be in 1..10");
        }
        String authorSession = "iter_author";
        List<TeamTopologySpec.MemberNode> members = new ArrayList<>();
        String prevReviewer = null;
        for (int round = 1; round <= maxRounds; round++) {
            String authorAlias = "author_r" + round;
            String reviewerAlias = "reviewer_r" + round;
            members.add(
                    new TeamTopologySpec.MemberNode(
                            authorAlias,
                            authorRoleId,
                            round == 1 ? initialGoal : "Revise draft addressing reviewer feedback",
                            prevReviewer == null ? List.of() : List.of(prevReviewer),
                            round > 1,
                            authorSession,
                            perMemberTokens,
                            100_000L,
                            8,
                            4));
            members.add(
                    new TeamTopologySpec.MemberNode(
                            reviewerAlias,
                            reviewerRoleId,
                            "Review draft round " + round,
                            List.of(authorAlias),
                            false,
                            "iter_reviewer_r" + round,
                            perMemberTokens,
                            100_000L,
                            8,
                            4));
            prevReviewer = reviewerAlias;
        }
        return execute(
                engine,
                parentSession,
                new TeamTopologySpec(
                        "iterative-review",
                        TeamTopologySpec.Pattern.ITERATIVE_REVIEW_LOOP,
                        members),
                0,
                Duration.ofMinutes(2));
    }

    /**
     * Registers {@code team.spawn_topology@1}, {@code peer.send@1}, and {@code peer.poll@1} into a
     * standard Merak {@link ToolRegistry} so any coordinator Agent can dynamically expand teams and
     * communicate with peers inside Merak's standard 5-stage authorization &amp; budget loop.
     */
    public static void registerTeamTools(
            ToolRegistry registry,
            MerakEngine engine,
            DynamicTeamCoordinator coordinator,
            int currentDepth) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(coordinator, "coordinator");

        registry.register(
                new ToolDescriptor(
                        TOOL_SPAWN_TOPOLOGY,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.NONE,
                        Duration.ofMinutes(2),
                        "team",
                        2,
                        0L,
                        Set.of("team.spawn"),
                        coordinator.policy().requireApprovalOnSpawn(),
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    TeamTopologySpec spec = TeamTopologySpec.fromValues(call.arguments());
                    TeamExecutionResult res =
                            coordinator.execute(
                                    engine,
                                    "parent",
                                    spec,
                                    currentDepth,
                                    Duration.ofMinutes(2));
                    if (!res.succeed()) {
                        return CompletableFuture.failedStage(
                                res.cause() != null
                                        ? res.cause()
                                        : new IllegalStateException("Dynamic team failed"));
                    }
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("topologyId", res.topologyId());
                    out.put("succeed", true);
                    Map<String, Object> membersMap = new LinkedHashMap<>();
                    res.memberOutputs().forEach((k, v) -> membersMap.put(k, v.asMap()));
                    out.put("members", membersMap);
                    return CompletableFuture.completedStage(Values.copyOf(out));
                });

        registry.register(
                new ToolDescriptor(
                        TOOL_PEER_SEND,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.IDEMPOTENT,
                        Duration.ofSeconds(10),
                        "team",
                        8,
                        0L,
                        Set.of("team.peer"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    Values args = call.arguments();
                    String from = args.require("from", String.class);
                    String to = args.require("to", String.class);
                    String topic = args.require("topic", String.class);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> payload =
                            (Map<String, Object>) args.get("payload").orElse(Map.of());
                    PeerMailbox.PeerMessage msg =
                            coordinator.peerMailbox().send(from, to, topic, Values.copyOf(payload));
                    return CompletableFuture.completedStage(
                            Values.copyOf(Map.of("sequence", msg.sequence(), "sent", true)));
                });

        registry.register(
                new ToolDescriptor(
                        TOOL_PEER_POLL,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(10),
                        "team",
                        8,
                        0L,
                        Set.of("team.peer"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String recipient = call.arguments().require("recipient", String.class);
                    List<PeerMailbox.PeerMessage> drained = coordinator.peerMailbox().poll(recipient);
                    List<Map<String, Object>> rows =
                            drained.stream()
                                    .map(
                                            m ->
                                                    Map.<String, Object>of(
                                                            "sequence",
                                                            m.sequence(),
                                                            "from",
                                                            m.fromAgent(),
                                                            "topic",
                                                            m.topic(),
                                                            "payload",
                                                            m.payload().asMap()))
                                    .toList();
                    return CompletableFuture.completedStage(Values.copyOf(Map.of("messages", rows)));
                });
    }

    private static AgentDefinition clampDefinition(AgentDefinition base, BudgetSlice slice) {
        return new AgentDefinition(
                base.model(),
                base.modelClient(),
                base.modelConfiguration(),
                base.systemInstructions(),
                base.tools(),
                base.allowedTools(),
                base.grantedScopes(),
                base.outputSchema(),
                slice.clamp(base.limits()),
                base.authorizationPolicy(),
                base.graphPolicy());
    }

    private static String sanitizeSessionName(String raw) {
        String cleaned = raw.replaceAll("[^A-Za-z0-9_.-]", "_");
        if (cleaned.length() > 64) {
            cleaned = cleaned.substring(0, 64);
        }
        return cleaned;
    }
}
