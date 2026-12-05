package merak.internal;

import merak.api.MerakJobResult;
import merak.api.Values;
import merak.api.NodeIdentity;
import merak.api.AttemptIdentity;
import merak.api.CompletionRejection;
import merak.api.RunIdentitySnapshot;
import merak.api.NodeSnapshot;
import merak.api.NodeState;
import merak.graph.ActorAgentGraph;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.EnumMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/** 由唯一owner串行调用的协调状态；不创建Actor、线程、任务实例或调用业务代码。 */
final class ExecutionCoordinator {
    record Activation(
            ActorAgentGraph.Node node,
            AttemptIdentity attempt,
            Map<String, Values> inputs,
            Values inherited,
            Map<String, Values> inputResults,
            Map<String, merak.api.InputOutcome> inputOutcomes,
            Optional<String> joinWinner) {
        Activation {
            inputs = Collections.unmodifiableMap(new LinkedHashMap<>(inputs));
            inputResults = Collections.unmodifiableMap(new LinkedHashMap<>(inputResults));
            inputOutcomes = Collections.unmodifiableMap(new LinkedHashMap<>(inputOutcomes));
        }
    }

    record Terminal(
            MerakJobResult.Status status,
            Throwable cause,
            Map<String, Values> outputs,
            Values result) {
        Terminal {
            outputs = Collections.unmodifiableMap(new LinkedHashMap<>(outputs));
        }
    }

    record Transition(Optional<CompletionRejection> rejection, Optional<Terminal> terminal) {
        boolean accepted() {
            return rejection.isEmpty();
        }
    }

    private record Contribution(Values output, Values result) {}

    private ActorAgentGraph graph;
    private RuntimeTopology topology;
    private final UUID runId;
    private final AtomicReference<RunIdentitySnapshot> identities;
    private final NodeSnapshotIndex nodeStates;
    private final Values parameters;
    private final Map<String, Contribution> completed = new HashMap<>();
    private final Map<String, merak.api.InputOutcome> outcomes = new HashMap<>();
    private final Map<String, Map<String, merak.api.InputOutcome>> edges = new HashMap<>();
    private final Map<String, String> winners = new HashMap<>();
    private final Map<String, Map<String, merak.api.InputOutcome>> selectedInputs = new HashMap<>();
    private final Map<String, java.util.Set<String>> branchSelections = new HashMap<>();
    private final Map<String, Integer> remaining = new HashMap<>();
    private final ArrayDeque<String> ready = new ArrayDeque<>();
    private final Map<String, UUID> heldBy = new HashMap<>();
    private final Map<UUID, merak.api.PreparedEvolution> holds = new LinkedHashMap<>();
    private final Map<String, AttemptIdentity> stopping = new LinkedHashMap<>();
    private final Map<UUID, merak.api.ScopeTopologySnapshot.Barrier> barriers =
            new LinkedHashMap<>();
    private final Set<UUID> restoredClaims = new java.util.HashSet<>();
    private final Map<String, AttemptIdentity> inFlight = new HashMap<>();
    // 异步等待保留Actor；子图等待释放Actor。两者保留尝试额度，不占worker窗口。
    private final java.util.Set<AttemptIdentity> asyncWaiting = new java.util.HashSet<>();
    private final Map<String, AttemptIdentity> issued = new HashMap<>();

    private static final class Protocol {
        final java.util.Set<UUID> acceptedEvents = new java.util.HashSet<>();
        final Map<CompletionRejection, Long> rejections = new EnumMap<>(CompletionRejection.class);
        AttemptIdentity lastAttempt;
        long revision, sequence, acceptedBeforeRestore;
        final long ownerEpoch;
        CoordinatorCheckpoint.Protocol restoredSource;

        Protocol() {
            this(0);
        }

        Protocol(long ownerEpoch) {
            if (ownerEpoch < 0) throw new IllegalArgumentException("Negative owner epoch");
            this.ownerEpoch = ownerEpoch;
        }
    }

    private final Protocol protocol;
    private final String path;
    private final long iteration;
    private boolean finished;
    private boolean hasContributions;
    private boolean topologyCheckpointEnabled;

    ExecutionCoordinator(ActorAgentGraph graph) {
        this(UUID.randomUUID(), graph, new AtomicReference<>());
    }

    ExecutionCoordinator(
            UUID runId, ActorAgentGraph graph, AtomicReference<RunIdentitySnapshot> identities) {
        this(runId, graph, identities, new NodeSnapshotIndex());
    }

    ExecutionCoordinator(
            UUID runId,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex nodeStates) {
        this(runId, graph, identities, nodeStates, Values.empty());
    }

    ExecutionCoordinator(
            UUID runId,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex nodeStates,
            Values parameters) {
        this(runId, graph, identities, nodeStates, parameters, "/", 0, new Protocol());
    }

    ExecutionCoordinator(
            UUID runId,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex nodeStates,
            Values parameters,
            long ownerEpoch) {
        this(runId, graph, identities, nodeStates, parameters, "/", 0, new Protocol(ownerEpoch));
    }

    private ExecutionCoordinator(
            UUID runId,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex nodeStates,
            Values parameters,
            String path,
            long iteration,
            Protocol protocol) {
        this(runId, graph, identities, nodeStates, parameters, path, iteration, protocol, true);
    }

    private ExecutionCoordinator(
            UUID runId,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex nodeStates,
            Values parameters,
            String path,
            long iteration,
            Protocol protocol,
            boolean publishInitial) {
        this.graph = Objects.requireNonNull(graph, "graph");
        topology = new RuntimeTopology(graph);
        this.runId = Objects.requireNonNull(runId, "runId");
        this.identities = Objects.requireNonNull(identities, "identities");
        this.protocol = protocol;
        this.path = path;
        this.iteration = iteration;
        this.nodeStates = Objects.requireNonNull(nodeStates, "nodeStates");
        nodeStates.initialize(runId, graph, protocol.revision, publishInitial);
        nodeStates.bindTopology(topology);
        this.parameters = Objects.requireNonNull(parameters, "parameters");
        for (var node : graph.plan().nodes().values()) {
            remaining.put(node.id(), node.dependencies().size());
            edges.put(node.id(), new LinkedHashMap<>());
            if (node.dependencies().isEmpty()) ready.add(node.id());
        }
        publishIdentitySnapshot();
    }

    ExecutionCoordinator childScope(
            ActorAgentGraph graph, Values parameters, String path, long iteration) {
        advance();
        return new ExecutionCoordinator(
                runId,
                graph,
                identities,
                nodeStates.childScope(path, iteration),
                parameters,
                path,
                iteration,
                protocol);
    }

    int workingCount() {
        return inFlight.size() - asyncWaiting.size();
    }

    NodeSnapshotIndex index() {
        return nodeStates;
    }

    ActorAgentGraph graph() {
        return graph;
    }

    long topologyRevision() {
        return topology.revision();
    }

    Map<String, UUID> heldMembers() {
        return Map.copyOf(heldBy);
    }

    Optional<AttemptIdentity> stoppingAttempt(String id) {
        return Optional.ofNullable(stopping.get(id));
    }

    void restoreHoldProtection(
            Map<UUID, merak.api.PreparedEvolution> restoredHolds,
            Map<UUID, merak.api.ScopeTopologySnapshot.Barrier> restoredBarriers,
            Map<UUID, UUID> previousTokens) {
        if (!holds.isEmpty() || !barriers.isEmpty())
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        var expected = new LinkedHashMap<String, UUID>();
        restoredHolds.forEach(
                (id, hold) ->
                        hold.members()
                                .keySet()
                                .forEach(
                                        member -> {
                                            if (expected.put(member, previousTokens.get(id))
                                                    != null)
                                                throw CheckpointValues.invalid(
                                                        merak.api.InvalidCheckpointException.Reason
                                                                .STATE);
                                        }));
        restoredBarriers.forEach(
                (id, barrier) ->
                        barrier.region()
                                .members()
                                .forEach(
                                        member -> {
                                            if (expected.put(member, previousTokens.get(id))
                                                    != null)
                                                throw CheckpointValues.invalid(
                                                        merak.api.InvalidCheckpointException.Reason
                                                                .STATE);
                                        }));
        var claimed =
                restoredHolds.keySet().stream()
                        .map(previousTokens::get)
                        .collect(java.util.stream.Collectors.toSet());
        var expectedStops = new LinkedHashMap<String, AttemptIdentity>();
        restoredHolds.values().stream()
                .filter(hold -> hold.stopPhase() == merak.api.PreparedEvolution.StopPhase.STOPPING)
                .forEach(hold -> expectedStops.putAll(hold.stoppedAttempts()));
        if (!expected.equals(heldBy)
                || !claimed.equals(restoredClaims)
                || !expectedStops.equals(stopping))
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        restoredClaims.clear();
        heldBy.clear();
        restoredHolds.forEach(
                (id, hold) -> {
                    holds.put(id, hold);
                    hold.members().keySet().forEach(member -> heldBy.put(member, id));
                    nodeStates.publishHold(hold);
                });
        restoredBarriers.forEach(
                (id, barrier) -> {
                    barriers.put(id, barrier);
                    barrier.region().members().forEach(member -> heldBy.put(member, id));
                    nodeStates.publishBarrier(barrier);
                });
    }

    List<UUID> completedBarriers() {
        if (barriers.isEmpty()) return List.of();
        return barriers.values().stream()
                .filter(barrier -> nodeStates.get(barrier.controller().nodeId()).state().terminal())
                .map(merak.api.ScopeTopologySnapshot.Barrier::leaseId)
                .toList();
    }

    void barrier(merak.api.ScopeTopologySnapshot.Barrier barrier) {
        if (finished
                || !graph.nodes().containsKey(barrier.controller().nodeId())
                || !nodeStates
                        .get(barrier.controller().nodeId())
                        .identity()
                        .equals(barrier.controller()))
            throw new IllegalArgumentException("Wrong barrier scope");
        for (String id : barrier.region().members())
            if (heldBy.containsKey(id)
                    || !graph.nodes().containsKey(id)
                    || nodeStates.get(id).attemptsStarted() != 0)
                throw new IllegalArgumentException("Barrier target is not available");
        advance();
        barriers.put(barrier.leaseId(), barrier);
        barrier.region().members().forEach(id -> heldBy.put(id, barrier.leaseId()));
        nodeStates.publishBarrier(barrier);
        publishIdentitySnapshot();
    }

    void claimBarrier(merak.api.PreparedEvolution prepared) {
        var barrier = barriers.get(prepared.leaseId());
        if (barrier == null) {
            if (holds.containsKey(prepared.leaseId())) return;
            throw new merak.api.GraphEvolutionException(
                    merak.api.GraphEvolutionException.Reason.HOLD_EXPIRED);
        }
        if (!barrier.controller().equals(prepared.owner().node())
                || validate(prepared.owner()) != null
                || prepared.topologyRevision() != topology.revision())
            throw new merak.api.GraphEvolutionException(
                    merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
        advance();
        barriers.remove(prepared.leaseId());
        nodeStates.removeBarrier(barrier.region().name());
        holds.put(prepared.leaseId(), prepared);
        nodeStates.publishHold(prepared);
        publishIdentitySnapshot();
    }

    void hold(merak.api.PreparedEvolution prepared) {
        if (finished
                || validate(prepared.owner()) != null
                || prepared.topologyRevision() != topology.revision())
            throw new merak.api.GraphEvolutionException(
                    merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
        var closing = new java.util.LinkedHashSet<UUID>();
        holds.forEach(
                (id, old) -> {
                    if (old.owner()
                            .equals(prepared.stoppedAttempts().get(old.owner().node().nodeId())))
                        closing.add(id);
                });
        barriers.forEach(
                (id, barrier) -> {
                    var stopped = prepared.stoppedAttempts().get(barrier.controller().nodeId());
                    if (stopped != null && stopped.node().equals(barrier.controller()))
                        closing.add(id);
                });
        for (var member : prepared.members().entrySet()) {
            var node =
                    graph.nodes().containsKey(member.getKey())
                            ? nodeStates.get(member.getKey())
                            : null;
            boolean stopping =
                    node != null
                            && prepared.stopPhase()
                                    == merak.api.PreparedEvolution.StopPhase.STOPPING
                            && node.latestAttempt()
                                    .filter(
                                            attempt ->
                                                    attempt.identity()
                                                            .equals(
                                                                    prepared.stoppedAttempts()
                                                                            .get(member.getKey())))
                                    .isPresent()
                            && (node.state() == NodeState.RUNNING
                                    || node.state() == NodeState.ASYNC_WAIT
                                    || node.state() == NodeState.QUEUED
                                    || node.state() == NodeState.WAITING_EVENT
                                    || node.state() == NodeState.CHILD_WAIT
                                    || node.state() == NodeState.RETRY_WAIT
                                    || node.state() == NodeState.READY);
            if (node == null
                    || member.getKey().equals(prepared.owner().node().nodeId())
                    || !topology.nodes()
                            .get(member.getKey())
                            .instanceId()
                            .equals(member.getValue().instanceId())
                    || !node.identity().equals(member.getValue().node().identity())
                    || !stopping
                            && (node.attemptsStarted() != 0
                                    || node.state() != NodeState.PENDING
                                            && node.state() != NodeState.READY))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.TARGET_STARTED);
            if (heldBy.containsKey(member.getKey())
                    && !closing.contains(heldBy.get(member.getKey())))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.HOLD_CONFLICT);
        }
        advance();
        holds.put(prepared.leaseId(), prepared);
        prepared.members().keySet().forEach(id -> heldBy.put(id, prepared.leaseId()));
        if (prepared.stopPhase() == merak.api.PreparedEvolution.StopPhase.STOPPING)
            stopping.putAll(prepared.stoppedAttempts());
        // Install replacement protection before closing old leases; no transferred member can enter
        // ready dispatch.
        for (UUID id : closing) {
            var terminal = holds.containsKey(id) ? releaseHold(id) : releaseBarrier(id);
            if (terminal.isPresent())
                throw new IllegalStateException(
                        "Closing a hold terminated its active replacement owner");
        }
        nodeStates.publishHold(prepared);
        publishIdentitySnapshot();
    }

    void confirmStopping(UUID id) {
        var prepared = holds.get(id);
        if (prepared == null
                || prepared.stopPhase() != merak.api.PreparedEvolution.StopPhase.STOPPING
                || prepared.topologyRevision() != topology.revision())
            throw new merak.api.GraphEvolutionException(
                    merak.api.GraphEvolutionException.Reason.REVISION_CONFLICT);
        advance();
        prepared.stoppedAttempts().forEach((name, attempt) -> cancelHeldAttempt(name, attempt));
        publishIdentitySnapshot();
    }

    void confirmedHold(merak.api.PreparedEvolution prepared) {
        holds.put(prepared.leaseId(), prepared);
        nodeStates.publishHold(prepared);
    }

    private void cancelHeldAttempt(String name, AttemptIdentity attempt) {
        stopping.remove(name, attempt);
        if (!graph.nodes().containsKey(name)
                || !nodeStates.get(name).identity().equals(attempt.node())) return;
        if (nodeStates.get(name).state() == NodeState.READY) ready.remove(name);
        var active = inFlight.remove(name);
        if (active != null) asyncWaiting.remove(active);
        if (!nodeStates.get(name).state().terminal())
            nodeStates.publish(
                    NodeLifecycle.finish(nodeStates.get(name), NodeState.CANCELLED),
                    protocol.revision);
    }

    Optional<Terminal> releaseHold(UUID id) {
        var prepared = holds.remove(id);
        if (prepared == null) return Optional.empty();
        nodeStates.removeHold(id);
        if (!finished && !prepared.stoppedAttempts().isEmpty()) {
            advance();
            heldBy.entrySet().removeIf(entry -> entry.getValue().equals(id));
            for (var entry : prepared.stoppedAttempts().entrySet())
                if (graph.nodes().containsKey(entry.getKey())
                        && nodeStates
                                .get(entry.getKey())
                                .identity()
                                .equals(entry.getValue().node())) {
                    cancelHeldAttempt(entry.getKey(), entry.getValue());
                    outcomes.put(entry.getKey(), merak.api.InputOutcome.state(NodeState.CANCELLED));
                    var terminal = propagate(entry.getKey(), Optional.empty());
                    if (terminal.isPresent()) return terminal;
                }
        }
        return releaseMembers(id, prepared.members().keySet());
    }

    Optional<Terminal> releaseBarrier(UUID id) {
        var barrier = barriers.remove(id);
        if (barrier == null) return Optional.empty();
        nodeStates.removeBarrier(barrier.region().name());
        return releaseMembers(id, barrier.region().members());
    }

    private Optional<Terminal> releaseMembers(UUID id, java.util.Set<String> members) {
        heldBy.entrySet().removeIf(entry -> entry.getValue().equals(id));
        if (finished) return Optional.empty();
        advance();
        for (String target : graph.nodes().keySet())
            if (members.contains(target) && nodeStates.get(target).state() == NodeState.PENDING) {
                var terminal = resolvePending(target);
                if (terminal.isPresent()) return terminal;
                if (outcomes.containsKey(target)) {
                    terminal = propagate(target, Optional.empty());
                    if (terminal.isPresent()) return terminal;
                }
            }
        publishIdentitySnapshot();
        return outcomes.size() == graph.nodes().size()
                ? terminate(MerakJobResult.Status.SUCCEEDED, null)
                : Optional.empty();
    }

    RuntimeTopology.Change preparePatch(
            ActorAgentGraph candidate,
            long expectedRevision,
            AttemptIdentity source,
            java.util.Set<String> replaced) {
        return preparePatch(candidate, expectedRevision, source, replaced, java.util.Set.of());
    }

    RuntimeTopology.Change preparePatch(
            ActorAgentGraph candidate,
            long expectedRevision,
            AttemptIdentity source,
            java.util.Set<String> replaced,
            java.util.Set<String> revocableQueued) {
        return preparePatch(
                candidate, expectedRevision, source, replaced, revocableQueued, Map.of());
    }

    RuntimeTopology.Change preparePatch(
            ActorAgentGraph candidate,
            long expectedRevision,
            AttemptIdentity source,
            java.util.Set<String> replaced,
            java.util.Set<String> revocableQueued,
            Map<String, AttemptIdentity> stopped) {
        if (finished
                || validate(source) != null
                || !source.equals(inFlight.get(source.node().nodeId())))
            throw new merak.api.GraphEvolutionException(
                    merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
        return topology.prepare(
                candidate,
                expectedRevision,
                source.node().nodeId(),
                nodeStates.scopeSnapshots(),
                replaced,
                revocableQueued,
                stopped);
    }

    Transition completePatch(
            UUID eventId,
            AttemptIdentity attempt,
            RuntimeTopology.Change change,
            Values output,
            Values result) {
        var invalid = completionRejection(eventId, attempt);
        if (invalid != null) return rejected(invalid);
        if (change.before() != topology)
            throw new merak.api.GraphEvolutionException(
                    merak.api.GraphEvolutionException.Reason.REVISION_CONFLICT);
        Objects.requireNonNull(output);
        Objects.requireNonNull(result);
        synchronized (nodeStates.topologyLock()) {
            graph = change.after().graph();
            topology = change.after();
            advance();
            ready.removeIf(change.changed()::contains);
            for (String id : change.changed()) {
                var active = inFlight.remove(id);
                if (active != null) asyncWaiting.remove(active);
                edges.remove(id);
                remaining.remove(id);
                selectedInputs.remove(id);
                winners.remove(id);
                issued.remove(id);
                var node = graph.nodes().get(id);
                if (node == null) continue;
                var resolved = new LinkedHashMap<String, merak.api.InputOutcome>();
                for (String dependency : graph.plan().nodes().get(id).dependencies())
                    if (outcomes.containsKey(dependency))
                        resolved.put(dependency, edgeOutcome(dependency, id));
                edges.put(id, resolved);
                remaining.put(id, node.dependencies().size() - resolved.size());
            }
            nodeStates.reviseTopology(change, protocol.revision);
            var transition = complete(eventId, attempt, output, result, null);
            if (transition.terminal().isPresent()) return transition;
            for (String id : graph.nodes().keySet())
                if (change.changed().contains(id)
                        && nodeStates.get(id).state() == NodeState.PENDING) {
                    var terminal = resolvePending(id);
                    if (terminal.isPresent()) return new Transition(Optional.empty(), terminal);
                    if (outcomes.containsKey(id)) {
                        terminal = propagate(id, Optional.empty());
                        if (terminal.isPresent()) return new Transition(Optional.empty(), terminal);
                    }
                }
            var terminal =
                    outcomes.size() == graph.nodes().size()
                            ? terminate(MerakJobResult.Status.SUCCEEDED, null)
                            : Optional.<Terminal>empty();
            publishIdentitySnapshot();
            return new Transition(Optional.empty(), terminal);
        }
    }

    private merak.api.InputOutcome edgeOutcome(String source, String target) {
        var selected = branchSelections.get(source);
        if (selected != null
                && graph.nodes().get(source).controls().ports().entrySet().stream()
                        .noneMatch(
                                port ->
                                        port.getValue().equals(target)
                                                && selected.contains(port.getKey())))
            return merak.api.InputOutcome.state(NodeState.SKIPPED);
        return outcomes.get(source);
    }

    boolean isFinished() {
        return finished;
    }

    boolean canContinueWithGraph(AttemptIdentity source) {
        if (finished
                || !source.equals(inFlight.get(source.node().nodeId()))
                || !graph.successors().get(source.node().nodeId()).isEmpty()) return false;
        return graph.nodes().keySet().stream()
                .allMatch(
                        id ->
                                id.equals(source.node().nodeId())
                                        || nodeStates.get(id).state().terminal());
    }

    RunIdentitySnapshot identitySnapshot() {
        return identities.get();
    }

    Optional<AttemptIdentity> attempt(String id) {
        return Optional.ofNullable(issued.get(id));
    }

    NodeSnapshot nodeSnapshot(String id) {
        return nodeStates.get(id);
    }

    List<Activation> takeReady(long window) {
        return takeReady(window, Integer.MAX_VALUE);
    }

    boolean hasReady(long window) {
        if (finished
                || window <= 0
                || inFlight.size() - asyncWaiting.size() >= window
                || ready.isEmpty()) return false;
        if (heldBy.isEmpty()) return true;
        for (var id : ready) if (!heldBy.containsKey(id)) return true;
        return false;
    }

    List<Activation> takeReady(long window, int maximum) {
        if (window < 0) throw new IllegalArgumentException("Window must not be negative");
        if (maximum < 1) throw new IllegalArgumentException("Activation count must be positive");
        if (finished
                || window == 0
                || ready.isEmpty()
                || inFlight.size() - asyncWaiting.size() >= window) return List.of();
        List<Activation> activations = new ArrayList<>();
        int candidates = ready.size();
        while (candidates-- > 0
                && !ready.isEmpty()
                && inFlight.size() - asyncWaiting.size() < window
                && activations.size() < maximum) {
            String queuedId = ready.remove();
            if (heldBy.containsKey(queuedId)) {
                ready.add(queuedId);
                continue;
            }
            var node = graph.nodes().get(queuedId);
            Map<String, Values> inputs = new LinkedHashMap<>();
            Map<String, Values> inputResults = new LinkedHashMap<>();
            Map<String, merak.api.InputOutcome> acceptedInputs = new LinkedHashMap<>();
            var resolved = selectedInputs.getOrDefault(node.id(), edges.get(node.id()));
            graph.plan()
                    .nodes()
                    .get(node.id())
                    .dependencies()
                    .forEach(
                            id -> {
                                var edge =
                                        resolved.getOrDefault(
                                                id,
                                                merak.api.InputOutcome.state(
                                                        nodeStates.get(id).state()));
                                acceptedInputs.put(id, edge);
                                if (edge.state() == NodeState.SUCCEEDED
                                        && (node.controls().join()
                                                        != merak.graph.JoinPolicy.ANY_SUCCESS
                                                || id.equals(winners.get(node.id())))) {
                                    inputs.put(id, edge.output());
                                    inputResults.put(id, edge.result());
                                }
                            });
            List<Values> contributions = new ArrayList<>();
            java.util.Set<String> winnerAncestors = null;
            if (node.controls().join() == merak.graph.JoinPolicy.ANY_SUCCESS
                    && winners.containsKey(node.id())) {
                winnerAncestors = new java.util.HashSet<>(graph.ancestors(winners.get(node.id())));
                winnerAncestors.add(winners.get(node.id()));
            }
            if (hasContributions)
                for (String id : graph.ancestors(node.id())) {
                    if (winnerAncestors != null && !winnerAncestors.contains(id)) continue;
                    var contribution = completed.get(id);
                    if (contribution == null) continue;
                    Values result = contribution.result();
                    if (result.size() != 0 || result.defaultValue() != null)
                        contributions.add(result);
                }
            advance();
            var attempt =
                    new AttemptIdentity(
                            nodeStates.get(node.id()).identity(),
                            Math.incrementExact(nodeStates.get(node.id()).attemptsStarted()),
                            UUID.randomUUID(),
                            protocol.ownerEpoch,
                            protocol.revision);
            nodeStates.publish(
                    NodeLifecycle.queued(nodeStates.get(node.id()), attempt), protocol.revision);
            inFlight.put(node.id(), attempt);
            issued.put(node.id(), attempt);
            protocol.lastAttempt = attempt;
            activations.add(
                    new Activation(
                            node,
                            attempt,
                            inputs,
                            Values.mergeAll(contributions),
                            inputResults,
                            acceptedInputs,
                            Optional.ofNullable(winners.get(node.id()))));
        }
        publishIdentitySnapshot();
        return List.copyOf(activations);
    }

    Transition complete(
            UUID eventId,
            AttemptIdentity attempt,
            Values output,
            Values result,
            Throwable failure) {
        return complete(eventId, attempt, output, result, failure, Optional.empty());
    }

    Transition complete(
            UUID eventId,
            AttemptIdentity attempt,
            Values output,
            Values result,
            Throwable failure,
            Optional<java.util.Set<String>> selection) {
        CompletionRejection invalid = completionRejection(eventId, attempt);
        if (invalid != null) return rejected(invalid);
        String id = attempt.node().nodeId();
        if (failure == null) {
            Objects.requireNonNull(output, "output");
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(selection, "selection")
                    .ifPresent(graph.nodes().get(id).controls()::validateSelection);
        }
        advance();
        protocol.acceptedEvents.add(eventId);
        protocol.lastAttempt = attempt;
        inFlight.remove(id);
        asyncWaiting.remove(attempt);
        if (failure != null) {
            var state =
                    failure instanceof CheckpointFailure restored
                            ? restored.nodeState
                            : failure instanceof merak.api.AttemptTimeoutException
                                            || failure
                                                    instanceof merak.api.EventWaitTimeoutException
                                    ? NodeState.TIMED_OUT
                                    : failure instanceof java.util.concurrent.CancellationException
                                                    || failure instanceof InterruptedException
                                            ? NodeState.CANCELLED
                                            : NodeState.FAILED;
            nodeStates.publish(NodeLifecycle.finish(nodeStates.get(id), state), protocol.revision);
            outcomes.put(
                    id,
                    new merak.api.InputOutcome(
                            state,
                            Values.empty(),
                            Values.empty(),
                            Optional.of(CheckpointFailure.type(failure))));
            if (!handled(id))
                return new Transition(
                        Optional.empty(), terminate(MerakJobResult.Status.FAILED, failure));
        } else {
            nodeStates.publish(
                    NodeLifecycle.finish(nodeStates.get(id), NodeState.SUCCEEDED),
                    protocol.revision);
            completed.put(id, new Contribution(output, result));
            outcomes.put(
                    id,
                    new merak.api.InputOutcome(
                            NodeState.SUCCEEDED, output, result, Optional.empty()));
            selection.ifPresent(ports -> branchSelections.put(id, java.util.Set.copyOf(ports)));
            hasContributions |= result.size() != 0 || result.defaultValue() != null;
        }
        for (var hold : List.copyOf(holds.values()))
            if (hold.owner().equals(attempt)) {
                var terminal = releaseHold(hold.leaseId());
                if (terminal.isPresent()) return new Transition(Optional.empty(), terminal);
            }
        for (var barrier : List.copyOf(barriers.values()))
            if (barrier.controller().equals(attempt.node())) {
                var terminal = releaseBarrier(barrier.leaseId());
                if (terminal.isPresent()) return new Transition(Optional.empty(), terminal);
            }
        Optional<Terminal> terminal = propagate(id, failure == null ? selection : Optional.empty());
        if (terminal.isEmpty() && outcomes.size() == graph.nodes().size())
            terminal = terminate(MerakJobResult.Status.SUCCEEDED, null);
        publishIdentitySnapshot();
        return new Transition(Optional.empty(), terminal);
    }

    private boolean handled(String source) {
        var successors = graph.successors().get(source);
        return !successors.isEmpty()
                && successors.stream()
                        .allMatch(
                                target ->
                                        graph.nodes()
                                                .get(target)
                                                .controls()
                                                .handledFailureInputs()
                                                .contains(source));
    }

    private Optional<Terminal> propagate(String source, Optional<java.util.Set<String>> selection) {
        var pending = new ArrayDeque<String>();
        pending.add(source);
        while (!pending.isEmpty()) {
            String ended = pending.remove();
            var outcome = outcomes.get(ended);
            var controls = graph.nodes().get(ended).controls();
            for (String target : graph.successors().get(ended)) {
                var edge = outcome;
                if (ended.equals(source) && selection.isPresent()) {
                    boolean selected =
                            controls.ports().entrySet().stream()
                                    .anyMatch(
                                            port ->
                                                    port.getValue().equals(target)
                                                            && selection
                                                                    .get()
                                                                    .contains(port.getKey()));
                    if (!selected) edge = merak.api.InputOutcome.state(NodeState.SKIPPED);
                }
                if (edges.get(target).putIfAbsent(ended, edge) != null) continue;
                remaining.compute(target, (key, count) -> count - 1);
                if (nodeStates.get(target).state() != NodeState.PENDING
                        || heldBy.containsKey(target)) continue;
                var terminal = resolvePending(target);
                if (terminal.isPresent()) return terminal;
                if (outcomes.containsKey(target)) pending.add(target);
            }
        }
        return Optional.empty();
    }

    private Optional<Terminal> resolvePending(String target) {
        if (heldBy.containsKey(target)) return Optional.empty();
        var states = new ArrayList<NodeState>();
        for (String dependency : graph.plan().nodes().get(target).dependencies())
            states.add(
                    edges.get(target)
                            .getOrDefault(
                                    dependency, merak.api.InputOutcome.state(NodeState.PENDING))
                            .state());
        var join = graph.nodes().get(target).controls().join();
        var decision =
                graph.nodes().get(target).dependencies().isEmpty()
                        ? merak.graph.JoinPolicy.Decision.EXECUTE
                        : join.decide(states);
        if (decision == merak.graph.JoinPolicy.Decision.WAIT) return Optional.empty();
        if (decision == merak.graph.JoinPolicy.Decision.EXECUTE) {
            if (join == merak.graph.JoinPolicy.ANY_SUCCESS && !states.isEmpty()) {
                String winner =
                        graph.plan().nodes().get(target).dependencies().stream()
                                .filter(
                                        id ->
                                                edges.get(target).containsKey(id)
                                                        && edges.get(target).get(id).state()
                                                                == NodeState.SUCCEEDED)
                                .findFirst()
                                .orElseThrow();
                winners.put(target, winner);
                var snapshot = new LinkedHashMap<String, merak.api.InputOutcome>();
                for (String dependency : graph.plan().nodes().get(target).dependencies())
                    snapshot.put(
                            dependency,
                            edges.get(target)
                                    .getOrDefault(
                                            dependency,
                                            merak.api.InputOutcome.state(NodeState.PENDING)));
                selectedInputs.put(target, Collections.unmodifiableMap(snapshot));
            }
            nodeStates.publish(NodeLifecycle.ready(nodeStates.get(target)), protocol.revision);
            ready.add(target);
            return Optional.empty();
        }
        NodeState terminal =
                switch (decision) {
                    case FAIL -> NodeState.FAILED;
                    case CANCEL -> NodeState.CANCELLED;
                    default -> NodeState.SKIPPED;
                };
        nodeStates.publish(
                NodeLifecycle.inputTerminal(nodeStates.get(target), terminal), protocol.revision);
        outcomes.put(target, merak.api.InputOutcome.state(terminal));
        if (terminal == NodeState.FAILED && !handled(target))
            return terminate(
                    MerakJobResult.Status.FAILED,
                    new IllegalStateException(
                            "Required successful inputs were not available: " + target));
        if (terminal == NodeState.CANCELLED && !handled(target))
            return terminate(
                    MerakJobResult.Status.CANCELLED,
                    new java.util.concurrent.CancellationException(
                            "Required input was cancelled: " + target));
        return Optional.empty();
    }

    Transition retry(UUID eventId, AttemptIdentity attempt) {
        return retry(eventId, attempt, merak.api.AttemptState.FAILED);
    }

    Transition retry(UUID eventId, AttemptIdentity attempt, merak.api.AttemptState failureState) {
        CompletionRejection invalid = completionRejection(eventId, attempt);
        if (invalid != null) return rejected(invalid);
        NodeSnapshot next =
                NodeLifecycle.retry(nodeStates.get(attempt.node().nodeId()), failureState);
        advance();
        protocol.acceptedEvents.add(eventId);
        protocol.lastAttempt = attempt;
        String id = attempt.node().nodeId();
        inFlight.remove(id);
        asyncWaiting.remove(attempt);
        nodeStates.publish(next, protocol.revision);
        publishIdentitySnapshot();
        return new Transition(Optional.empty(), Optional.empty());
    }

    boolean releaseRetry(AttemptIdentity failedAttempt) {
        if (finished || validate(failedAttempt) != null) return false;
        String id = failedAttempt.node().nodeId();
        if (nodeStates.get(id).state() != NodeState.RETRY_WAIT) return false;
        advance();
        nodeStates.publish(NodeLifecycle.ready(nodeStates.get(id)), protocol.revision);
        ready.add(id);
        publishIdentitySnapshot();
        return true;
    }

    Optional<Terminal> retryExpired(AttemptIdentity failedAttempt, Throwable failure) {
        if (finished || validate(failedAttempt) != null) return Optional.empty();
        var snapshot = nodeStates.get(failedAttempt.node().nodeId());
        if (snapshot.state() != NodeState.RETRY_WAIT && snapshot.state() != NodeState.READY)
            return Optional.empty();
        Objects.requireNonNull(failure, "failure");
        var next =
                NodeLifecycle.finish(
                        snapshot,
                        failure instanceof java.util.concurrent.TimeoutException
                                ? NodeState.TIMED_OUT
                                : NodeState.FAILED);
        advance();
        nodeStates.publish(next, protocol.revision);
        outcomes.put(
                failedAttempt.node().nodeId(),
                new merak.api.InputOutcome(
                        next.state(),
                        Values.empty(),
                        Values.empty(),
                        Optional.of(failure.getClass().getName())));
        if (handled(failedAttempt.node().nodeId())) {
            var terminal = propagate(failedAttempt.node().nodeId(), Optional.empty());
            if (terminal.isEmpty() && outcomes.size() == graph.nodes().size())
                terminal = terminate(MerakJobResult.Status.SUCCEEDED, null);
            publishIdentitySnapshot();
            return terminal;
        }
        return terminate(MerakJobResult.Status.FAILED, failure);
    }

    boolean waiting(AttemptIdentity attempt, NodeState next) {
        if (finished || validate(attempt) != null || !inFlight.containsKey(attempt.node().nodeId()))
            return false;
        if (nodeStates.get(attempt.node().nodeId()).state() == next) return false;
        NodeSnapshot changed = NodeLifecycle.waiting(nodeStates.get(attempt.node().nodeId()), next);
        if (next == NodeState.ASYNC_WAIT
                || next == NodeState.CHILD_WAIT
                || next == NodeState.WAITING_EVENT) asyncWaiting.add(attempt);
        else asyncWaiting.remove(attempt);
        advance();
        nodeStates.publish(changed, protocol.revision);
        publishIdentitySnapshot();
        return true;
    }

    boolean eventBlocked() {
        return !finished
                && ready.stream().noneMatch(id -> !heldBy.containsKey(id))
                && !inFlight.isEmpty()
                && inFlight.keySet().stream()
                        .allMatch(
                                id -> {
                                    var state = nodeStates.get(id).state();
                                    return state == NodeState.WAITING_EVENT
                                            || state == NodeState.CHILD_WAIT;
                                });
    }

    boolean acceptsTaskMetadata(AttemptIdentity attempt) {
        return !finished
                && validate(attempt) == null
                && inFlight.containsKey(attempt.node().nodeId());
    }

    boolean taskEvent(AttemptIdentity attempt, merak.api.TaskEvent event) {
        if (!acceptsTaskMetadata(attempt)) return false;
        advance();
        nodeStates.taskEvent(event, attempt, protocol.revision);
        publishIdentitySnapshot();
        return true;
    }

    void frameworkEvent(AttemptIdentity attempt, merak.api.TaskEvent event) {
        if (!runId.equals(attempt.node().runId())
                || attempt.ownerEpoch() != protocol.ownerEpoch
                || !path.equals(attempt.node().path())
                || iteration != attempt.node().iteration())
            throw new IllegalArgumentException("Framework event belongs to another scope");
        advance();
        nodeStates.taskEvent(event, attempt, protocol.revision);
        publishIdentitySnapshot();
    }

    void frameworkEvent(merak.api.TaskEvent event) {
        advance();
        nodeStates.frameworkEvent(event, protocol.revision);
        publishIdentitySnapshot();
    }

    boolean acceptsTaskSettlement(AttemptIdentity attempt) {
        return !finished
                && runId.equals(attempt.node().runId())
                && attempt.ownerEpoch() == protocol.ownerEpoch;
    }

    boolean settlementEvent(AttemptIdentity attempt, merak.api.TaskEvent event) {
        if (!acceptsTaskSettlement(attempt)) return false;
        advance();
        nodeStates.taskEvent(event, attempt, protocol.revision);
        publishIdentitySnapshot();
        return true;
    }

    boolean started(AttemptIdentity attempt) {
        if (finished
                || validate(attempt) != null
                || nodeStates.get(attempt.node().nodeId()).state() != NodeState.QUEUED)
            return false;
        return waiting(attempt, NodeState.RUNNING);
    }

    Optional<Terminal> stopped(AttemptIdentity attempt) {
        if (finished) return Optional.empty();
        CompletionRejection invalid = validate(attempt);
        if (invalid != null) {
            rejected(invalid);
            return Optional.empty();
        }
        if (!inFlight.containsKey(attempt.node().nodeId())) return Optional.empty();
        advance();
        nodeStates.publish(
                NodeLifecycle.finish(nodeStates.get(attempt.node().nodeId()), NodeState.FAILED),
                protocol.revision);
        return terminate(
                MerakJobResult.Status.FAILED,
                new IllegalStateException("Node actor terminated: " + attempt.node().nodeId()));
    }

    Optional<Terminal> terminate(MerakJobResult.Status status, Throwable cause) {
        Objects.requireNonNull(status, "status");
        if (finished) return Optional.empty();
        if (status == MerakJobResult.Status.SUCCEEDED && outcomes.size() != graph.nodes().size()) {
            throw new IllegalStateException("Cannot succeed before all nodes complete");
        }
        Map<String, Values> outputs = new LinkedHashMap<>();
        List<Values> contributions = new ArrayList<>();
        // 图声明序是合并合同；到达顺序及HashMap迭代顺序不得影响结果。
        for (String id : graph.nodes().keySet()) {
            var node = completed.get(id);
            if (node != null) {
                outputs.put(id, node.output());
                contributions.add(node.result());
            }
        }
        Values result = Values.mergeAll(contributions);
        if (graph.projectsOutput()) {
            Map<String, Values> results = new LinkedHashMap<>();
            completed.forEach((id, contribution) -> results.put(id, contribution.result()));
            var projection =
                    BindingResolver.project(
                            graph.outputMapping(),
                            parameters,
                            outputs,
                            results,
                            Values.empty(),
                            Values.empty(),
                            status == MerakJobResult.Status.SUCCEEDED);
            result = projection.values();
            if (projection.missing() != null) {
                status = MerakJobResult.Status.FAILED;
                cause = projection.missing();
            }
        }
        Terminal terminal = new Terminal(status, cause, outputs, result);
        advance();
        for (NodeSnapshot node : nodeStates.scopeSnapshots().values())
            if (!node.state().terminal()) {
                NodeState end =
                        status == MerakJobResult.Status.TIMED_OUT
                                ? NodeState.TIMED_OUT
                                : NodeState.CANCELLED;
                nodeStates.publish(NodeLifecycle.finish(node, end), protocol.revision);
            }
        finished = true;
        ready.clear();
        inFlight.clear();
        asyncWaiting.clear();
        heldBy.clear();
        holds.clear();
        stopping.clear();
        barriers.clear();
        restoredClaims.clear();
        nodeStates.clearHolds();
        publishIdentitySnapshot();
        return Optional.of(terminal);
    }

    CompletionRejection completionRejection(UUID eventId, AttemptIdentity attempt) {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(attempt, "attempt");
        if (finished) return CompletionRejection.TERMINAL;
        CompletionRejection invalid = validate(attempt);
        if (invalid != null) return invalid;
        if (protocol.acceptedEvents.contains(eventId)) return CompletionRejection.DUPLICATE_EVENT;
        String id = attempt.node().nodeId();
        if (!inFlight.containsKey(id))
            return nodeStates
                            .get(id)
                            .latestAttempt()
                            .filter(value -> value.state().terminal())
                            .isPresent()
                    ? CompletionRejection.DUPLICATE_COMPLETION
                    : CompletionRejection.NOT_RUNNING;
        return null;
    }

    private CompletionRejection validate(AttemptIdentity attempt) {
        NodeIdentity node = attempt.node();
        if (!runId.equals(node.runId())) return CompletionRejection.WRONG_RUN;
        if (!graph.nodes().containsKey(node.nodeId())) return CompletionRejection.UNKNOWN_NODE;
        if (!nodeStates.get(node.nodeId()).identity().equals(node))
            return CompletionRejection.WRONG_NODE_INSTANCE;
        if (attempt.ownerEpoch() != protocol.ownerEpoch)
            return CompletionRejection.WRONG_OWNER_EPOCH;
        AttemptIdentity expected = issued.get(node.nodeId());
        if (expected == null) return CompletionRejection.NOT_RUNNING;
        return expected.equals(attempt) ? null : CompletionRejection.WRONG_ATTEMPT;
    }

    Transition rejected(CompletionRejection reason) {
        protocol.rejections.merge(reason, 1L, Math::addExact);
        protocol.sequence = Math.incrementExact(protocol.sequence);
        nodeStates.rejected(reason, protocol.revision);
        publishIdentitySnapshot();
        return new Transition(Optional.of(reason), Optional.empty());
    }

    private void advance() {
        protocol.revision = Math.incrementExact(protocol.revision);
        protocol.sequence = Math.incrementExact(protocol.sequence);
    }

    private void publishIdentitySnapshot() {
        identities.set(
                new RunIdentitySnapshot(
                        runId,
                        protocol.revision,
                        nodeStates.sequence(protocol.sequence),
                        Math.addExact(
                                protocol.acceptedBeforeRestore, protocol.acceptedEvents.size()),
                        Optional.ofNullable(protocol.lastAttempt),
                        protocol.rejections));
    }

    Values checkpoint() {
        return captureCheckpoint().get();
    }

    java.util.function.Supplier<Values> captureCheckpoint() {
        return captureCheckpoint(false);
    }

    java.util.function.Supplier<Values> captureCheckpoint(boolean preserveTopologyIdentity) {
        var recordedEdges = new LinkedHashMap<String, Map<String, NodeState>>();
        edges.forEach((id, values) -> recordedEdges.put(id, edgeStates(values)));
        var recordedInputs = new LinkedHashMap<String, Map<String, NodeState>>();
        selectedInputs.forEach((id, values) -> recordedInputs.put(id, edgeStates(values)));
        var topologyImage =
                topology.revision() == 0
                                && !preserveTopologyIdentity
                                && !topologyCheckpointEnabled
                                && heldBy.isEmpty()
                        ? Optional.<TopologyCheckpoint.Image>empty()
                        : Optional.of(
                                TopologyCheckpoint.capture(
                                        topology, nodeStates.topologySnapshot()));
        var branches = new LinkedHashMap<String, java.util.Set<String>>();
        graph.nodes()
                .forEach(
                        (id, node) -> {
                            if (!node.controls().ports().isEmpty()
                                    && outcomes.containsKey(id)
                                    && outcomes.get(id).state() == NodeState.SUCCEEDED)
                                branches.put(
                                        id,
                                        branchSelections.getOrDefault(
                                                id, node.controls().ports().keySet()));
                        });
        var image =
                new CoordinatorCheckpoint.Scope(
                        runId,
                        "",
                        path,
                        iteration,
                        parameters,
                        nodeStates.scopeSnapshots(),
                        outcomes,
                        recordedEdges,
                        winners,
                        recordedInputs,
                        List.copyOf(ready),
                        finished,
                        protocolCheckpoint(),
                        topologyImage,
                        branches,
                        heldBy,
                        holds.isEmpty() ? restoredClaims : holds.keySet(),
                        stopping);
        var capturedGraph = graph;
        return () ->
                CoordinatorCheckpoint.encode(
                        new CoordinatorCheckpoint.Scope(
                                image.runId(),
                                definitionHash(capturedGraph),
                                image.path(),
                                image.iteration(),
                                image.parameters(),
                                image.nodes(),
                                image.outcomes(),
                                image.edges(),
                                image.winners(),
                                image.selectedInputs(),
                                image.ready(),
                                image.finished(),
                                image.protocol(),
                                image.topology(),
                                image.branchSelections(),
                                image.held(),
                                image.claimedHolds(),
                                image.stopping()));
    }

    void validateRestoredActivation(Activation activation) {
        String id = activation.node().id();
        var expected = selectedInputs.getOrDefault(id, edges.get(id));
        if (!activation.attempt().equals(inFlight.get(id))
                || !activation.joinWinner().equals(Optional.ofNullable(winners.get(id)))
                || !activation
                        .inputOutcomes()
                        .keySet()
                        .equals(graph.nodes().get(id).dependencies()))
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        for (var entry : activation.inputOutcomes().entrySet())
            if (!entry.getValue()
                    .equals(
                            expected.getOrDefault(
                                    entry.getKey(),
                                    merak.api.InputOutcome.state(NodeState.PENDING))))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
    }

    private CoordinatorCheckpoint.Protocol protocolCheckpoint() {
        return new CoordinatorCheckpoint.Protocol(
                protocol.ownerEpoch,
                protocol.revision,
                nodeStates.sequence(protocol.sequence),
                Math.addExact(protocol.acceptedBeforeRestore, protocol.acceptedEvents.size()),
                Optional.ofNullable(protocol.lastAttempt),
                protocol.rejections);
    }

    private static Map<String, NodeState> edgeStates(Map<String, merak.api.InputOutcome> source) {
        var result = new LinkedHashMap<String, NodeState>();
        source.forEach((key, value) -> result.put(key, value.state()));
        return result;
    }

    static ExecutionCoordinator restore(
            UUID runId,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex index,
            Values checkpoint,
            long ownerEpoch) {
        return restore(runId, graph, graph, identities, index, checkpoint, ownerEpoch);
    }

    static ExecutionCoordinator restore(
            UUID runId,
            ActorAgentGraph initialGraph,
            ActorAgentGraph graph,
            AtomicReference<RunIdentitySnapshot> identities,
            NodeSnapshotIndex index,
            Values checkpoint,
            long ownerEpoch) {
        var image = CoordinatorCheckpoint.decode(checkpoint);
        validateCheckpoint(runId, graph, image);
        if (!image.path().equals("/")
                || image.iteration() != 0
                || ownerEpoch <= image.protocol().ownerEpoch())
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.IDENTITY);
        var protocol = new Protocol(ownerEpoch);
        protocol.restoredSource = image.protocol();
        protocol.revision = image.protocol().revision();
        protocol.sequence = image.protocol().sequence();
        protocol.acceptedBeforeRestore = image.protocol().accepted();
        protocol.lastAttempt = image.protocol().lastAttempt().orElse(null);
        protocol.rejections.putAll(image.protocol().rejections());
        var restored =
                new ExecutionCoordinator(
                        runId,
                        graph,
                        identities,
                        index,
                        image.parameters(),
                        "/",
                        0,
                        protocol,
                        false);
        restored.importCheckpoint(image);
        index.initialPlan(initialGraph.plan());
        return restored;
    }

    ExecutionCoordinator restoreChildScope(ActorAgentGraph graph, Values checkpoint) {
        return restoreChildScope(graph, graph, checkpoint);
    }

    ExecutionCoordinator restoreChildScope(
            ActorAgentGraph initialGraph, ActorAgentGraph graph, Values checkpoint) {
        var image = CoordinatorCheckpoint.decode(checkpoint);
        validateCheckpoint(runId, graph, image);
        if (protocol.restoredSource == null
                || !protocol.restoredSource.equals(image.protocol())
                || protocol.revision != image.protocol().revision()
                || protocol.sequence != image.protocol().sequence()
                || !protocol.acceptedEvents.isEmpty()
                || image.path().equals(path)
                || !image.path().startsWith(path))
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.IDENTITY);
        var restored =
                new ExecutionCoordinator(
                        runId,
                        graph,
                        identities,
                        nodeStates.childScope(image.path(), image.iteration()),
                        image.parameters(),
                        image.path(),
                        image.iteration(),
                        protocol,
                        false);
        restored.importCheckpoint(image);
        restored.index().initialPlan(initialGraph.plan());
        return restored;
    }

    private void importCheckpoint(CoordinatorCheckpoint.Scope image) {
        image.topology()
                .ifPresent(
                        data -> {
                            topologyCheckpointEnabled = true;
                            topology = RuntimeTopology.restore(graph, data);
                            nodeStates.restoreTopology(topology, data.retired(), image.nodes());
                        });
        ready.clear();
        ready.addAll(image.ready());
        outcomes.putAll(image.outcomes());
        winners.putAll(image.winners());
        finished = image.finished();
        heldBy.putAll(image.held());
        stopping.putAll(image.stopping());
        restoredClaims.addAll(image.claimedHolds());
        var restoredNodes = new LinkedHashMap<String, NodeSnapshot>();
        image.nodes()
                .forEach(
                        (id, node) -> {
                            var latest =
                                    node.latestAttempt()
                                            .map(
                                                    attempt ->
                                                            node.state().terminal()
                                                                            || stopping.containsKey(
                                                                                    id)
                                                                    ? attempt
                                                                    : new merak.api.AttemptSnapshot(
                                                                            CheckpointValues.owned(
                                                                                    attempt
                                                                                            .identity(),
                                                                                    protocol.ownerEpoch),
                                                                            attempt.state()));
                            var restored =
                                    new NodeSnapshot(
                                            node.identity(),
                                            node.state(),
                                            node.attemptsStarted(),
                                            latest);
                            restoredNodes.put(id, restored);
                            latest.ifPresent(
                                    attempt -> {
                                        issued.put(id, attempt.identity());
                                        if (active(restored.state()) && !stopping.containsKey(id)) {
                                            inFlight.put(id, attempt.identity());
                                            if (restored.state() == NodeState.ASYNC_WAIT
                                                    || restored.state() == NodeState.CHILD_WAIT
                                                    || restored.state() == NodeState.WAITING_EVENT)
                                                asyncWaiting.add(attempt.identity());
                                        }
                                        if (protocol.lastAttempt != null
                                                && protocol.lastAttempt
                                                        .node()
                                                        .equals(node.identity()))
                                            protocol.lastAttempt = attempt.identity();
                                    });
                        });
        nodeStates.restoreScope(restoredNodes);
        image.outcomes()
                .forEach(
                        (id, outcome) -> {
                            if (outcome.state() == NodeState.SUCCEEDED) {
                                completed.put(
                                        id, new Contribution(outcome.output(), outcome.result()));
                                hasContributions |=
                                        outcome.result().size() != 0
                                                || outcome.result().defaultValue() != null;
                            }
                        });
        image.edges()
                .forEach(
                        (id, states) -> {
                            var restored = resolvedEdges(states, image.outcomes());
                            edges.put(id, restored);
                            remaining.put(
                                    id,
                                    graph.nodes().get(id).dependencies().size() - states.size());
                        });
        image.selectedInputs()
                .forEach(
                        (id, states) ->
                                selectedInputs.put(
                                        id,
                                        Collections.unmodifiableMap(
                                                resolvedEdges(states, image.outcomes()))));
        if (image.topology().isPresent()) branchSelections.putAll(image.branchSelections());
        else
            graph.nodes()
                    .forEach(
                            (id, node) -> {
                                if (!node.controls().ports().isEmpty()
                                        && image.outcomes().containsKey(id)
                                        && image.outcomes().get(id).state()
                                                == NodeState.SUCCEEDED) {
                                    var ports = new java.util.LinkedHashSet<String>();
                                    node.controls()
                                            .ports()
                                            .forEach(
                                                    (port, target) -> {
                                                        if (image.edges().get(target).get(id)
                                                                != NodeState.SKIPPED)
                                                            ports.add(port);
                                                    });
                                    branchSelections.put(id, java.util.Set.copyOf(ports));
                                }
                            });
        publishIdentitySnapshot();
    }

    private static Map<String, merak.api.InputOutcome> resolvedEdges(
            Map<String, NodeState> states, Map<String, merak.api.InputOutcome> outcomes) {
        var result = new LinkedHashMap<String, merak.api.InputOutcome>();
        states.forEach(
                (source, state) ->
                        result.put(
                                source,
                                state == NodeState.PENDING || state == NodeState.SKIPPED
                                        ? merak.api.InputOutcome.state(state)
                                        : outcomes.get(source)));
        return result;
    }

    private static boolean active(NodeState state) {
        return state == NodeState.QUEUED
                || state == NodeState.RUNNING
                || state == NodeState.ASYNC_WAIT
                || state == NodeState.CHILD_WAIT
                || state == NodeState.WAITING_EVENT;
    }

    private static String definitionHash(ActorAgentGraph graph) {
        return CheckpointValues.definitionHash(graph);
    }

    private static void validateCheckpoint(
            UUID runId, ActorAgentGraph graph, CoordinatorCheckpoint.Scope image) {
        var invalid = merak.api.InvalidCheckpointException.Reason.STATE;
        var protocol = image.protocol();
        if (!runId.equals(image.runId())
                || !image.path().startsWith("/")
                || !image.path().endsWith("/")
                || image.iteration() < 0
                || protocol.ownerEpoch() < 0)
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.IDENTITY);
        if (!definitionHash(graph).equals(image.definitionHash()))
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
        if (protocol.revision() < 0
                || protocol.sequence() < protocol.revision()
                || protocol.accepted() < 0
                || protocol.accepted() > protocol.revision()
                || protocol.rejections().values().stream().anyMatch(count -> count < 0))
            throw CheckpointValues.invalid(invalid);
        long rejected = 0;
        try {
            for (long count : protocol.rejections().values())
                rejected = Math.addExact(rejected, count);
        } catch (ArithmeticException overflow) {
            throw CheckpointValues.invalid(invalid);
        }
        if (rejected > protocol.sequence() - protocol.revision())
            throw CheckpointValues.invalid(invalid);
        protocol.lastAttempt()
                .ifPresent(
                        attempt -> {
                            if (!attempt.node().runId().equals(runId)
                                    || attempt.ownerEpoch() > protocol.ownerEpoch()
                                    || attempt.createdRevision() > protocol.revision())
                                throw CheckpointValues.invalid(
                                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
                        });
        var ids = graph.nodes().keySet();
        if (!image.nodes().keySet().equals(ids)
                || !image.edges().keySet().equals(ids)
                || !ids.containsAll(image.outcomes().keySet())
                || !ids.containsAll(image.winners().keySet())
                || !image.winners().keySet().equals(image.selectedInputs().keySet())
                || !ids.containsAll(image.ready())
                || new java.util.HashSet<>(image.ready()).size() != image.ready().size())
            throw CheckpointValues.invalid(invalid);
        if (image.topology().isPresent())
            TopologyCheckpoint.validate(
                    image.topology().orElseThrow(),
                    runId,
                    image.path(),
                    image.iteration(),
                    graph,
                    image.nodes(),
                    protocol);
        else if (image.nodes().values().stream()
                .anyMatch(node -> node.identity().generation() != 0))
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.IDENTITY);
        if (image.topology().isPresent()) {
            var branchIds = new java.util.HashSet<String>();
            graph.nodes()
                    .forEach(
                            (id, node) -> {
                                if (!node.controls().ports().isEmpty()
                                        && image.outcomes().containsKey(id)
                                        && image.outcomes().get(id).state() == NodeState.SUCCEEDED)
                                    branchIds.add(id);
                            });
            if (!branchIds.equals(image.branchSelections().keySet()))
                throw CheckpointValues.invalid(invalid);
            image.branchSelections()
                    .forEach(
                            (id, selected) -> {
                                var ports = graph.nodes().get(id).controls().ports();
                                if (!ports.keySet().containsAll(selected))
                                    throw CheckpointValues.invalid(invalid);
                                ports.forEach(
                                        (port, target) -> {
                                            var edge = image.edges().get(target).get(id);
                                            if (edge != null
                                                    && (edge == NodeState.SKIPPED)
                                                            == selected.contains(port))
                                                throw CheckpointValues.invalid(invalid);
                                        });
                            });
        }
        var ready = new java.util.HashSet<>(image.ready());
        if (!ids.containsAll(image.held().keySet()) || image.finished() && !image.held().isEmpty())
            throw CheckpointValues.invalid(invalid);
        for (var entry : image.stopping().entrySet()) {
            var node = image.nodes().get(entry.getKey());
            if (node == null
                    || !image.claimedHolds().contains(image.held().get(entry.getKey()))
                    || node.state().terminal()
                    || node.state() == NodeState.PENDING
                    || !node.latestAttempt()
                            .map(merak.api.AttemptSnapshot::identity)
                            .equals(Optional.of(entry.getValue())))
                throw CheckpointValues.invalid(invalid);
        }
        for (var held : image.held().keySet()) {
            var node = image.nodes().get(held);
            boolean cancelled =
                    node.state() == NodeState.CANCELLED
                            && node.attemptsStarted() > 0
                            && !image.outcomes().containsKey(held)
                            && image.claimedHolds().contains(image.held().get(held));
            if (!cancelled
                    && !image.stopping().containsKey(held)
                    && (node.attemptsStarted() != 0
                            || node.state() != NodeState.PENDING
                                    && node.state() != NodeState.READY))
                throw CheckpointValues.invalid(invalid);
        }
        for (String id : ids) {
            var node = image.nodes().get(id);
            var definition = graph.nodes().get(id);
            var outcome = image.outcomes().get(id);
            if ((node.state() == NodeState.READY) != ready.contains(id)
                    || image.finished() && !node.state().terminal()
                    || !validNodeState(node)) throw CheckpointValues.invalid(invalid);
            node.latestAttempt()
                    .ifPresent(
                            attempt -> {
                                if (attempt.identity().ownerEpoch() > protocol.ownerEpoch()
                                        || !node.state().terminal()
                                                && !image.stopping().containsKey(id)
                                                && attempt.identity().ownerEpoch()
                                                        != protocol.ownerEpoch()
                                        || attempt.identity().createdRevision()
                                                > protocol.revision())
                                    throw CheckpointValues.invalid(
                                            merak.api.InvalidCheckpointException.Reason.IDENTITY);
                            });
            if (outcome != null
                            && (!outcome.state().terminal()
                                    || outcome.state() != node.state()
                                    || outcome.state() == NodeState.SUCCEEDED
                                            && outcome.failureType().isPresent())
                    || node.state() == NodeState.SUCCEEDED && outcome == null)
                throw CheckpointValues.invalid(invalid);
            var edges = image.edges().get(id);
            if (!definition.dependencies().containsAll(edges.keySet()))
                throw CheckpointValues.invalid(invalid);
            validateEdges(graph, id, definition, edges, image, false);
            if (image.winners().containsKey(id)) {
                var selected = image.selectedInputs().get(id);
                String winner = image.winners().get(id);
                if (definition.controls().join() != merak.graph.JoinPolicy.ANY_SUCCESS
                        || !selected.keySet().equals(definition.dependencies())
                        || selected.get(winner) != NodeState.SUCCEEDED
                        || node.state() == NodeState.PENDING)
                    throw CheckpointValues.invalid(invalid);
                validateEdges(graph, id, definition, selected, image, true);
            } else if (!definition.dependencies().isEmpty()
                    && definition.controls().join() == merak.graph.JoinPolicy.ANY_SUCCESS
                    && (active(node.state())
                            || node.state() == NodeState.READY
                            || node.state() == NodeState.RETRY_WAIT
                            || node.state() == NodeState.SUCCEEDED))
                throw CheckpointValues.invalid(invalid);
            if (!image.finished()) {
                if (definition.dependencies().isEmpty()) {
                    if (node.state() == NodeState.PENDING && !image.held().containsKey(id))
                        throw CheckpointValues.invalid(invalid);
                } else {
                    var resolved = image.selectedInputs().getOrDefault(id, edges);
                    var states =
                            graph.plan().nodes().get(id).dependencies().stream()
                                    .map(source -> resolved.getOrDefault(source, NodeState.PENDING))
                                    .toList();
                    var decision = definition.controls().join().decide(states);
                    if (node.state() == NodeState.PENDING
                                    && decision != merak.graph.JoinPolicy.Decision.WAIT
                                    && !image.held().containsKey(id)
                            || (active(node.state())
                                            || node.state() == NodeState.READY
                                            || node.state() == NodeState.RETRY_WAIT)
                                    && decision != merak.graph.JoinPolicy.Decision.EXECUTE)
                        throw CheckpointValues.invalid(invalid);
                }
                for (String source : definition.dependencies())
                    if (image.outcomes().containsKey(source) && !edges.containsKey(source))
                        throw CheckpointValues.invalid(invalid);
            }
        }
    }

    private static void validateEdges(
            ActorAgentGraph graph,
            String target,
            ActorAgentGraph.Node definition,
            Map<String, NodeState> edges,
            CoordinatorCheckpoint.Scope image,
            boolean selected) {
        for (var edge : edges.entrySet()) {
            String source = edge.getKey();
            var state = edge.getValue();
            var outcome = image.outcomes().get(source);
            if (!definition.dependencies().contains(source))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            if (selected && state == NodeState.PENDING) continue;
            boolean omittedBranch =
                    outcome != null
                            && state == NodeState.SKIPPED
                            && outcome.state() == NodeState.SUCCEEDED
                            && graph.nodes().get(source).controls().ports().containsValue(target);
            if (!state.terminal() || outcome == null || state != outcome.state() && !omittedBranch)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        }
    }

    static boolean validNodeState(NodeSnapshot node) {
        if (node.state() == NodeState.PENDING || node.state() == NodeState.SKIPPED)
            return node.latestAttempt().isEmpty();
        if (node.state() == NodeState.READY)
            return node.latestAttempt().isEmpty()
                    || node.latestAttempt().get().state() == merak.api.AttemptState.FAILED
                    || node.latestAttempt().get().state() == merak.api.AttemptState.TIMED_OUT;
        if (node.latestAttempt().isEmpty())
            return node.state().terminal() && node.state() != NodeState.SUCCEEDED;
        var attempt = node.latestAttempt().get().state();
        if (node.state() == NodeState.RETRY_WAIT)
            return attempt == merak.api.AttemptState.FAILED
                    || attempt == merak.api.AttemptState.TIMED_OUT;
        if (node.state().terminal())
            return attempt.terminal()
                    && (node.state() == NodeState.SUCCEEDED
                            ? attempt == merak.api.AttemptState.SUCCEEDED
                            : attempt != merak.api.AttemptState.SUCCEEDED);
        return attempt.name().equals(node.state().name());
    }
}
