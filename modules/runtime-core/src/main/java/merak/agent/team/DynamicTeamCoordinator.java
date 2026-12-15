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
 * <p>Wave 3 hardening:
 * <ul>
 *   <li>Atomic quota check/reservation under {@code quotaLock} with guaranteed {@code try/finally}
 *       rollback of both {@link BudgetSlice}s and spawn counters on any failure;</li>
 *   <li>Genuine {@link Semaphore} enforcement of {@code policy.maxConcurrentSubAgents()};</li>
 *   <li>Verified caller identity propagation in {@code registerTeamTools}, idempotent
 *       {@code peer.send@1} deduplication by {@code operationKey}, and accurate {@code Effect.WRITE /
 *       Recovery.NONE} declaration on mutating {@code peer.poll@1};</li>
 *   <li>Durable JDBC checkpoint/restore via {@link JdbcTeamStateStore};</li>
 *   <li>Composable {@link #compileSubgraph} for single-{@code runId} {@code EvolveGraph} embedding.</li>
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
    private final Object quotaLock = new Object();
    private final AtomicInteger totalSpawned = new AtomicInteger(0);
    private final Map<String, AtomicInteger> roleSpawnCounts = new ConcurrentHashMap<>();
    private final Semaphore concurrencySemaphore;
    private final ConcurrentHashMap<String, PeerMailbox.PeerMessage> sentByOperationKey =
            new ConcurrentHashMap<>();

    public DynamicTeamCoordinator(
            AgentTeamPolicy policy, TeamBudgetLedger budgetLedger, PeerMailbox peerMailbox) {
        this.policy = Objects.requireNonNull(policy, "policy");
        this.budgetLedger = Objects.requireNonNull(budgetLedger, "budgetLedger");
        this.peerMailbox = Objects.requireNonNull(peerMailbox, "peerMailbox");
        this.concurrencySemaphore = new Semaphore(Math.max(1, policy.maxConcurrentSubAgents()));
    }

    public AgentTeamPolicy policy() { return policy; }
    public TeamBudgetLedger budgetLedger() { return budgetLedger; }
    public PeerMailbox peerMailbox() { return peerMailbox; }

    /** Persists budget ledger, peer mailbox, and spawn quota counters into {@link JdbcTeamStateStore}. */
    public void checkpointTo(JdbcTeamStateStore store, String teamRunId) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(teamRunId, "teamRunId");
        Map<String, Integer> counts = new LinkedHashMap<>();
        synchronized (quotaLock) {
            roleSpawnCounts.forEach((k, v) -> counts.put(k, v.get()));
            store.save(
                    new JdbcTeamStateStore.PersistedTeamState(
                            teamRunId,
                            budgetLedger.snapshotValues(),
                            peerMailbox.snapshot(),
                            totalSpawned.get(),
                            counts));
        }
    }

    /** Restores a full {@link DynamicTeamCoordinator} from {@link JdbcTeamStateStore}. */
    public static Optional<DynamicTeamCoordinator> restoreFrom(
            JdbcTeamStateStore store, String teamRunId, AgentTeamPolicy policy) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(teamRunId, "teamRunId");
        Objects.requireNonNull(policy, "policy");
        return store.load(teamRunId)
                .map(
                        state -> {
                            TeamBudgetLedger restoredBudget =
                                    TeamBudgetLedger.restore(state.budgetSnapshot());
                            PeerMailbox restoredMailbox =
                                    PeerMailbox.restore(policy, state.mailboxSnapshot());
                            DynamicTeamCoordinator coord =
                                    new DynamicTeamCoordinator(policy, restoredBudget, restoredMailbox);
                            coord.totalSpawned.set(state.totalSpawned());
                            state.roleSpawnCounts()
                                    .forEach(
                                            (role, cnt) ->
                                                    coord.roleSpawnCounts.put(role, new AtomicInteger(cnt)));
                            return coord;
                        });
    }

    /**
     * Compiles a {@link TeamTopologySpec} into an embeddable {@link ActorAgentGraph} (suitable for
     * single-{@code runId} {@code EvolveGraph} or parent fan-out composition) using caller-provided
     * pre-reserved slices.
     */
    public ActorAgentGraph compileSubgraph(
            TeamTopologySpec spec,
            Map<String, BudgetSlice> reservedSlices,
            Map<String, String> sessionNames) {
        Objects.requireNonNull(spec, "spec");
        ActorAgentGraph.Builder builder = ActorAgentGraph.builder();
        for (TeamTopologySpec.MemberNode member : spec.members()) {
            AgentRoleTemplate role = policy.requireRole(member.roleId());
            BudgetSlice slice = reservedSlices.get(member.alias());
            String sessionName = sessionNames.get(member.alias());
            // Keep identical contract across iterative resume rounds on the same sessionName!
            AgentDefinition clampedDef =
                    member.resumeExisting()
                            ? clampDefinitionForResume(role.definition(), slice)
                            : clampDefinition(role.definition(), slice);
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
        return builder.build();
    }

    /**
     * Compiles and executes a dynamic multi-agent {@link TeamTopologySpec} on the given
     * {@link MerakEngine} at the specified delegation depth, atomically reserving and settling
     * {@link BudgetSlice}s for every member (rolling back on any failure).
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
        int count = spec.members().size();
        if (count > policy.maxTotalSubAgents()) {
            throw new SecurityException(
                    "Topology member count exceeds maxTotalSubAgents: "
                            + count
                            + " > "
                            + policy.maxTotalSubAgents());
        }

        Map<String, BudgetSlice> reservedSlices = new LinkedHashMap<>();
        Map<String, String> sessionNames = new LinkedHashMap<>();
        Map<String, Integer> pendingRoleCounts = new LinkedHashMap<>();

        // 1. Atomic quota check + reservation under quotaLock (eliminates TOCTOU race!)
        synchronized (quotaLock) {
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
                                    : sanitizeSessionName(spec.topologyId() + "." + member.alias());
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
                totalSpawned.addAndGet(count);
                pendingRoleCounts.forEach((r, delta) -> roleSpawnCounts.get(r).addAndGet(delta));
            } catch (RuntimeException err) {
                for (BudgetSlice slice : reservedSlices.values()) {
                    budgetLedger.settle(slice.sliceId(), 0L, 0L, 0, 0);
                }
                throw err;
            }
        }

        int permits = Math.min(count, Math.max(1, policy.maxConcurrentSubAgents()));
        boolean permitsAcquired = false;
        boolean settled = false;
        JobHandle handle = null;
        try {
            concurrencySemaphore.acquire(permits);
            permitsAcquired = true;

            ActorAgentGraph teamGraph = compileSubgraph(spec, reservedSlices, sessionNames);
            handle =
                    engine.submit(
                            MerakJob.of("team." + spec.topologyId(), teamGraph)
                                    .withTimeout(timeout == null ? Duration.ofMinutes(2) : timeout));
            MerakJobResult jobResult = handle.await();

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
            settled = true;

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
        } finally {
            if (permitsAcquired) {
                concurrencySemaphore.release(permits);
            }
            if (!settled) {
                // Guaranteed cleanup on compile/submit/interrupt failure: zero leaked budget slices or quotas!
                for (BudgetSlice slice : reservedSlices.values()) {
                    budgetLedger.settle(slice.sliceId(), 0L, 0L, 0, 0);
                }
                synchronized (quotaLock) {
                    totalSpawned.addAndGet(-count);
                    pendingRoleCounts.forEach(
                            (r, delta) -> roleSpawnCounts.get(r).addAndGet(-delta));
                }
            }
        }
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

    /** Registers team tools without pinning a single caller identity (backward-compatible). */
    public static void registerTeamTools(
            ToolRegistry registry,
            MerakEngine engine,
            DynamicTeamCoordinator coordinator,
            int currentDepth) {
        registerTeamTools(registry, engine, coordinator, null, currentDepth);
    }

    /**
     * Registers {@code team.spawn_topology@1}, {@code peer.send@1}, and {@code peer.poll@1} into a
     * standard Merak {@link ToolRegistry}. When {@code boundCallerIdentity} is non-blank, caller
     * spoofing in {@code peer.send@1} ({@code from}) and mailbox theft in {@code peer.poll@1}
     * ({@code recipient}) are strictly rejected.
     */
    public static void registerTeamTools(
            ToolRegistry registry,
            MerakEngine engine,
            DynamicTeamCoordinator coordinator,
            String boundCallerIdentity,
            int currentDepth) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(coordinator, "coordinator");
        String fixedCaller =
                (boundCallerIdentity == null || boundCallerIdentity.isBlank())
                        ? null
                        : boundCallerIdentity.trim();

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
                    String parentSession =
                            fixedCaller != null
                                    ? fixedCaller
                                    : (ctx != null && ctx.attempt() != null
                                            ? ctx.attempt().node().runId() + ":" + ctx.attempt().node().nodeId()
                                            : "parent");
                    TeamExecutionResult res =
                            coordinator.execute(
                                    engine,
                                    parentSession,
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
                    String requestedFrom = args.require("from", String.class);
                    if (fixedCaller != null && !fixedCaller.equals(requestedFrom)) {
                        return CompletableFuture.failedStage(
                                new SecurityException(
                                        "Caller identity spoofing denied: expected from='"
                                                + fixedCaller
                                                + "' but got '"
                                                + requestedFrom
                                                + "'"));
                    }
                    String to = args.require("to", String.class);
                    String topic = args.require("topic", String.class);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> payload =
                            (Map<String, Object>) args.get("payload").orElse(Map.of());
                    String opKey = ctx != null ? ctx.operationKey() : null;
                    PeerMailbox.PeerMessage msg;
                    if (opKey != null) {
                        msg =
                                coordinator.sentByOperationKey.computeIfAbsent(
                                        opKey,
                                        k ->
                                                coordinator
                                                        .peerMailbox()
                                                        .send(
                                                                requestedFrom,
                                                                to,
                                                                topic,
                                                                Values.copyOf(payload)));
                    } else {
                        msg =
                                coordinator
                                        .peerMailbox()
                                        .send(requestedFrom, to, topic, Values.copyOf(payload));
                    }
                    return CompletableFuture.completedStage(
                            Values.copyOf(Map.of("sequence", msg.sequence(), "sent", true)));
                });

        registry.register(
                new ToolDescriptor(
                        TOOL_PEER_POLL,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.NONE,
                        Duration.ofSeconds(10),
                        "team",
                        8,
                        0L,
                        Set.of("team.peer"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String recipient = call.arguments().require("recipient", String.class);
                    if (fixedCaller != null && !fixedCaller.equals(recipient)) {
                        return CompletableFuture.failedStage(
                                new SecurityException(
                                        "Mailbox theft denied: caller '"
                                                + fixedCaller
                                                + "' cannot poll recipient '"
                                                + recipient
                                                + "'"));
                    }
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

    private static AgentDefinition clampDefinitionForResume(AgentDefinition base, BudgetSlice slice) {
        return clampDefinition(base, slice);
    }

    private static String sanitizeSessionName(String raw) {
        String cleaned = raw.replaceAll("[^A-Za-z0-9_.-]", "_");
        if (cleaned.length() > 64) {
            cleaned = cleaned.substring(0, 64);
        }
        return cleaned;
    }
}
