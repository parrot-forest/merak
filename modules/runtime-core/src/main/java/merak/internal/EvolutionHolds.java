package merak.internal;

import merak.api.*;
import merak.graph.GraphEvolutionHoldLimits;
import merak.graph.ActorAgentGraph;
import java.time.Instant;
import java.util.*;

/** Owner-only bounded hold ledger. Scheduling remains in the original coordinator. */
final class EvolutionHolds {
    record Entry(PreparedEvolution prepared, DeadlineBudget deadline) {
        boolean expired(Instant now) {
            return deadline.expired() || !prepared.expiresAt().isAfter(now);
        }
    }

    record Barrier(ScopeTopologySnapshot.Barrier snapshot, DeadlineBudget deadline) {
        boolean expired(Instant now) {
            return deadline.expired() || !snapshot.expiresAt().isAfter(now);
        }
    }

    private final Map<UUID, Entry> active = new LinkedHashMap<>();
    private final Map<UUID, Barrier> barriers = new LinkedHashMap<>();
    private final Map<UUID, HoldCheckpoint.Issue> issues = new LinkedHashMap<>();
    private final Map<UUID, UUID> origins = new HashMap<>();
    private final Map<UUID, List<HoldCheckpoint.StopProof>> stopProofs = new LinkedHashMap<>();
    private final Map<UUID, Map<AttemptIdentity, AttemptIdentity>> stopAliases =
            new LinkedHashMap<>();
    private final Map<UUID, List<StopRecoveryCheckpoint.Target>> pendingStops =
            new LinkedHashMap<>();
    private final Map<UUID, List<RevokedDispatchCheckpoint.Target>> pendingDispatches =
            new LinkedHashMap<>();
    private List<HoldCheckpoint.Live> pendingLive = List.of();
    private long issued;
    private long sequence;

    Set<String> retainedRegions(String path, UUID consumed) {
        var names = new LinkedHashSet<String>();
        barriers.values().stream()
                .map(Barrier::snapshot)
                .filter(barrier -> barrier.controller().path().equals(path))
                .forEach(barrier -> names.add(barrier.region().name()));
        active.forEach(
                (id, entry) -> {
                    if (!id.equals(consumed) && entry.prepared().owner().node().path().equals(path))
                        entry.prepared().region().ifPresent(names::add);
                });
        return names;
    }

    List<UUID> inScope(String path) {
        var ids = new ArrayList<UUID>();
        active.forEach(
                (id, entry) -> {
                    if (entry.prepared().owner().node().path().equals(path)) ids.add(id);
                });
        barriers.forEach(
                (id, entry) -> {
                    if (entry.snapshot().controller().path().equals(path)) ids.add(id);
                });
        return ids;
    }

    List<ScopeTopologySnapshot.Barrier> prepareRegions(
            ActorAgentGraph graph,
            ScopeTopologySnapshot topology,
            Instant wall,
            long monotonicNow) {
        var prepared = new ArrayList<Barrier>();
        int additional = graph.evolutionRegions().size();
        for (var region : graph.evolutionRegions().values()) {
            var limits =
                    graph.nodes()
                            .get(region.controller())
                            .evolutionPolicy()
                            .orElseThrow()
                            .holdLimits();
            if ((long) active.size() + barriers.size() + additional > limits.maxActivePerRun()
                    || issued + additional > limits.maxTotalPerRun()
                    || region.members().size() > limits.maxNodesPerHold()
                    || region.ttl().compareTo(limits.maxTtl()) > 0)
                throw rejected(GraphEvolutionException.Reason.LIMIT);
            var controller = topology.active().get(region.controller()).node().identity();
            for (String member : region.members()) {
                var node = topology.active().get(member).node();
                if (node.attemptsStarted() != 0
                        || node.state() != NodeState.PENDING && node.state() != NodeState.READY)
                    throw rejected(GraphEvolutionException.Reason.TARGET_STARTED);
                if (overlaps(topology.path(), member))
                    throw rejected(GraphEvolutionException.Reason.HOLD_CONFLICT);
            }
            prepared.add(
                    new Barrier(
                            new ScopeTopologySnapshot.Barrier(
                                    UUID.randomUUID(), region, controller, wall.plus(region.ttl())),
                            new DeadlineBudget(monotonicNow, region.ttl())));
        }
        long batchEnd = issued + additional;
        int admittedActive = active.size() + barriers.size() + additional;
        for (var barrier : prepared) {
            var snapshot = barrier.snapshot();
            var members = new LinkedHashMap<String, ScopeTopologySnapshot.Instance>();
            snapshot.region().members().forEach(id -> members.put(id, topology.active().get(id)));
            issues.put(
                    snapshot.leaseId(),
                    new HoldCheckpoint.Issue(
                            ++issued,
                            batchEnd,
                            admittedActive,
                            snapshot.leaseId(),
                            snapshot.controller(),
                            Optional.empty(),
                            topology.revision(),
                            snapshot.region().ttl().toNanos(),
                            Optional.of(snapshot.region().name()),
                            HoldCheckpoint.members(members),
                            Map.of(),
                            HoldCheckpoint.Kind.REGION,
                            ++sequence,
                            0,
                            Set.of()));
            barriers.put(snapshot.leaseId(), barrier);
        }
        return prepared.stream().map(Barrier::snapshot).toList();
    }

    PreparedEvolution claim(
            AttemptIdentity source,
            PrepareEvolutionRequest request,
            ScopeTopologySnapshot topology,
            Instant wall) {
        if (request.region() == null)
            throw rejected(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        if (request.expectedTopologyRevision() != topology.revision())
            throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
        var owner = topology.active().get(source.node().nodeId());
        if (owner == null
                || owner.node()
                        .latestAttempt()
                        .filter(attempt -> attempt.identity().equals(source))
                        .isEmpty()) throw rejected(GraphEvolutionException.Reason.STALE_ATTEMPT);
        for (var entry : active.values())
            if (entry.prepared().region().filter(request.region()::equals).isPresent()
                    && entry.prepared().owner().node().path().equals(source.node().path())) {
                if (!entry.prepared().owner().equals(source))
                    throw rejected(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                if (entry.expired(wall))
                    throw rejected(GraphEvolutionException.Reason.HOLD_EXPIRED);
                if (entry.prepared().topologyRevision() != topology.revision())
                    throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
                return entry.prepared();
            }
        var barrier =
                barriers.values().stream()
                        .filter(
                                value ->
                                        value.snapshot()
                                                        .controller()
                                                        .path()
                                                        .equals(source.node().path())
                                                && value.snapshot()
                                                        .region()
                                                        .name()
                                                        .equals(request.region()))
                        .findFirst()
                        .orElseThrow(() -> rejected(GraphEvolutionException.Reason.HOLD_EXPIRED));
        if (barrier.expired(wall)) throw rejected(GraphEvolutionException.Reason.HOLD_EXPIRED);
        if (!barrier.snapshot().controller().equals(source.node()))
            throw rejected(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
        var members = new LinkedHashMap<String, ScopeTopologySnapshot.Instance>();
        barrier.snapshot()
                .region()
                .members()
                .forEach(id -> members.put(id, topology.active().get(id)));
        var receipt =
                new PreparedEvolution(
                        barrier.snapshot().leaseId(),
                        source,
                        topology.revision(),
                        barrier.snapshot().expiresAt(),
                        members,
                        Optional.of(request.region()),
                        merak.api.PreparedEvolution.StopPhase.NONE,
                        java.util.Map.of());
        barriers.remove(receipt.leaseId());
        active.put(receipt.leaseId(), new Entry(receipt, barrier.deadline()));
        return receipt;
    }

    private boolean overlaps(String path, String id) {
        return overlaps(path, id, Set.of());
    }

    private boolean overlaps(String path, String id, Set<UUID> closing) {
        return active.entrySet().stream()
                        .anyMatch(
                                entry ->
                                        !closing.contains(entry.getKey())
                                                && entry.getValue()
                                                        .prepared()
                                                        .owner()
                                                        .node()
                                                        .path()
                                                        .equals(path)
                                                && entry.getValue()
                                                        .prepared()
                                                        .members()
                                                        .containsKey(id))
                || barriers.entrySet().stream()
                        .anyMatch(
                                entry ->
                                        !closing.contains(entry.getKey())
                                                && entry.getValue()
                                                        .snapshot()
                                                        .controller()
                                                        .path()
                                                        .equals(path)
                                                && entry.getValue()
                                                        .snapshot()
                                                        .region()
                                                        .members()
                                                        .contains(id));
    }

    Set<UUID> closingFor(PrepareEvolutionRequest request, ScopeTopologySnapshot topology) {
        if (!request.stopRunning()) return Set.of();
        var result = new LinkedHashSet<UUID>();
        var attempts = new HashSet<AttemptIdentity>();
        for (String name : request.nodes()) {
            var member = topology.active().get(name);
            if (member != null)
                member.node()
                        .latestAttempt()
                        .ifPresent(attempt -> attempts.add(attempt.identity()));
        }
        active.forEach(
                (id, entry) -> {
                    if (attempts.contains(entry.prepared().owner())) result.add(id);
                });
        barriers.forEach(
                (id, barrier) -> {
                    if (attempts.stream()
                            .anyMatch(
                                    attempt ->
                                            attempt.node().equals(barrier.snapshot().controller())))
                        result.add(id);
                });
        return Set.copyOf(result);
    }

    PreparedEvolution prepare(
            AttemptIdentity source,
            PrepareEvolutionRequest request,
            ScopeTopologySnapshot topology,
            GraphEvolutionHoldLimits limits,
            Instant wall,
            long monotonicNow) {
        return prepare(source, request, topology, limits, wall, monotonicNow, false);
    }

    PreparedEvolution prepareDispatchRevocation(
            AttemptIdentity source,
            PrepareEvolutionRequest request,
            ScopeTopologySnapshot topology,
            GraphEvolutionHoldLimits limits,
            Instant wall,
            long monotonicNow) {
        if (!request.stopRunning()) throw rejected(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        return prepare(source, request, topology, limits, wall, monotonicNow, true);
    }

    private PreparedEvolution prepare(
            AttemptIdentity source,
            PrepareEvolutionRequest request,
            ScopeTopologySnapshot topology,
            GraphEvolutionHoldLimits limits,
            Instant wall,
            long monotonicNow,
            boolean control) {
        if (!source.node().path().equals(topology.path())
                || source.node().iteration() != topology.iteration())
            throw rejected(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        if (request.expectedTopologyRevision() != topology.revision())
            throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
        var owner = topology.active().get(source.node().nodeId());
        if (owner == null
                || owner.node()
                        .latestAttempt()
                        .filter(attempt -> attempt.identity().equals(source))
                        .isEmpty()
                || owner.node().state() != NodeState.RUNNING
                        && owner.node().state() != NodeState.ASYNC_WAIT
                        && !(control && owner.node().state() == NodeState.CHILD_WAIT))
            throw rejected(GraphEvolutionException.Reason.STALE_ATTEMPT);
        var closing = closingFor(request, topology);
        if (active.size() + barriers.size() - closing.size() >= limits.maxActivePerRun()
                || issued >= limits.maxTotalPerRun()
                || request.nodes().size() > limits.maxNodesPerHold()
                || request.ttl().compareTo(limits.maxTtl()) > 0)
            throw rejected(GraphEvolutionException.Reason.LIMIT);
        long ttl = request.ttl().toNanos();
        var expires = wall.plus(request.ttl());
        for (UUID id : closing) {
            var entry = active.get(id);
            var barrier = barriers.get(id);
            var names =
                    entry == null
                            ? barrier.snapshot().region().members()
                            : entry.prepared().members().keySet();
            if (Collections.disjoint(names, request.nodes())) continue;
            if (entry != null && entry.prepared().stopPhase() != PreparedEvolution.StopPhase.NONE)
                throw rejected(GraphEvolutionException.Reason.HOLD_CONFLICT);
            if (entry == null ? barrier.expired(wall) : entry.expired(wall))
                throw rejected(GraphEvolutionException.Reason.HOLD_EXPIRED);
            ttl =
                    Math.min(
                            ttl,
                            (entry == null ? barrier.deadline() : entry.deadline())
                                    .remainingNanos());
            var oldExpires =
                    entry == null ? barrier.snapshot().expiresAt() : entry.prepared().expiresAt();
            if (oldExpires.isBefore(expires)) expires = oldExpires;
        }
        if (ttl <= 0) throw rejected(GraphEvolutionException.Reason.HOLD_EXPIRED);
        var members = new LinkedHashMap<String, ScopeTopologySnapshot.Instance>();
        var stopped = new LinkedHashMap<String, AttemptIdentity>();
        for (String id : request.nodes()) {
            var member = topology.active().get(id);
            if (id.equals(source.node().nodeId()) || member == null)
                throw rejected(GraphEvolutionException.Reason.INVALID_BOUNDARY);
            if (member.node().attemptsStarted() != 0
                    || member.node().state() != NodeState.PENDING
                            && member.node().state() != NodeState.READY) {
                if (!request.stopRunning()
                        || member.node().state().terminal()
                        || member.node().state() != NodeState.RUNNING
                                && member.node().state() != NodeState.ASYNC_WAIT
                                && member.node().state() != NodeState.QUEUED
                                && member.node().state() != NodeState.WAITING_EVENT
                                && member.node().state() != NodeState.CHILD_WAIT
                                && member.node().state() != NodeState.RETRY_WAIT
                                && member.node().state() != NodeState.READY)
                    throw rejected(GraphEvolutionException.Reason.TARGET_STARTED);
                stopped.put(id, member.node().latestAttempt().orElseThrow().identity());
            }
            if (overlaps(topology.path(), id, closing))
                throw rejected(GraphEvolutionException.Reason.HOLD_CONFLICT);
            members.put(id, member);
        }
        if (request.stopRunning() && stopped.isEmpty())
            throw rejected(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        var prepared =
                new PreparedEvolution(
                        UUID.randomUUID(),
                        source,
                        topology.revision(),
                        expires,
                        members,
                        Optional.empty(),
                        stopped.isEmpty()
                                ? PreparedEvolution.StopPhase.NONE
                                : PreparedEvolution.StopPhase.STOPPING,
                        stopped);
        int admittedActive = active.size() + barriers.size() - closing.size() + 1;
        active.put(
                prepared.leaseId(),
                new Entry(
                        prepared,
                        new DeadlineBudget(monotonicNow, java.time.Duration.ofNanos(ttl))));
        issued++;
        issues.put(
                prepared.leaseId(),
                new HoldCheckpoint.Issue(
                        issued,
                        issued,
                        admittedActive,
                        prepared.leaseId(),
                        source.node(),
                        Optional.of(source),
                        topology.revision(),
                        request.ttl().toNanos(),
                        Optional.empty(),
                        HoldCheckpoint.members(members),
                        stopped,
                        control
                                ? HoldCheckpoint.Kind.DISPATCH
                                : request.stopRunning()
                                        ? HoldCheckpoint.Kind.STOP
                                        : HoldCheckpoint.Kind.PREPARE,
                        ++sequence,
                        0,
                        closing.stream()
                                .map(this::issueId)
                                .collect(java.util.stream.Collectors.toSet())));
        return prepared;
    }

    Optional<Entry> get(UUID id) {
        return Optional.ofNullable(active.get(id));
    }

    PreparedEvolution confirm(UUID id, ScopeTopologySnapshot topology) {
        var entry = active.get(id);
        if (entry == null) throw rejected(GraphEvolutionException.Reason.HOLD_EXPIRED);
        var old = entry.prepared();
        if (old.stopPhase() != PreparedEvolution.StopPhase.STOPPING
                || old.topologyRevision() != topology.revision())
            throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
        var members = new LinkedHashMap<String, ScopeTopologySnapshot.Instance>();
        old.members()
                .forEach(
                        (name, member) -> {
                            var current = topology.active().get(name);
                            if (current == null
                                    || !current.instanceId().equals(member.instanceId()))
                                throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
                            members.put(name, current);
                        });
        var prepared =
                new PreparedEvolution(
                        old.leaseId(),
                        old.owner(),
                        old.topologyRevision(),
                        old.expiresAt(),
                        members,
                        old.region(),
                        PreparedEvolution.StopPhase.CONFIRMED,
                        old.stoppedAttempts());
        active.put(id, new Entry(prepared, entry.deadline()));
        return prepared;
    }

    PreparedEvolution confirm(
            UUID id,
            ScopeTopologySnapshot topology,
            Map<AttemptIdentity, DispatchGate.Lease> targets) {
        var proofs =
                targets.entrySet().stream()
                        .map(
                                entry -> {
                                    if (!entry.getKey().equals(entry.getValue().attempt()))
                                        throw CheckpointValues.invalid(
                                                InvalidCheckpointException.Reason.IDENTITY);
                                    return new HoldCheckpoint.StopProof(
                                            entry.getKey(),
                                            entry.getValue().state().name(),
                                            entry.getValue().stopProof().checkpoint());
                                })
                        .toList();
        return confirm(id, topology, proofs);
    }

    PreparedEvolution confirm(
            UUID id, ScopeTopologySnapshot topology, List<HoldCheckpoint.StopProof> proofs) {
        if (proofs.stream().map(HoldCheckpoint.StopProof::attempt).distinct().count()
                != proofs.size())
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
        var prepared = confirm(id, topology);
        stopProofs.put(issueId(id), List.copyOf(proofs));
        pendingStops.remove(issueId(id));
        pendingDispatches.remove(issueId(id));
        recordAliases(id, proofs.stream().map(HoldCheckpoint.StopProof::attempt).toList());
        return prepared;
    }

    Map<UUID, List<HoldCheckpoint.StopProof>> stopProofs() {
        return Map.copyOf(stopProofs);
    }

    Map<UUID, Map<AttemptIdentity, AttemptIdentity>> stopAliases() {
        return Map.copyOf(stopAliases);
    }

    Map<UUID, List<StopRecoveryCheckpoint.Target>> pendingStops() {
        return Map.copyOf(pendingStops);
    }

    Map<UUID, List<RevokedDispatchCheckpoint.Target>> pendingDispatches() {
        return Map.copyOf(pendingDispatches);
    }

    boolean dispatch(UUID token) {
        return issues.get(issueId(token)).kind() == HoldCheckpoint.Kind.DISPATCH;
    }

    void recordRevoking(
            UUID token,
            List<HoldCheckpoint.StopProof> confirmed,
            List<RevokedDispatchCheckpoint.Target> pending) {
        var entry = active.get(token);
        if (entry == null
                || !dispatch(token)
                || entry.prepared().stopPhase() != PreparedEvolution.StopPhase.STOPPING)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        stopProofs.put(issueId(token), List.copyOf(confirmed));
        pendingDispatches.put(issueId(token), List.copyOf(pending));
    }

    void resolveDispatch(UUID token, AttemptIdentity attempt, long epoch) {
        var id = issueId(token);
        var pending = pendingDispatches.getOrDefault(id, List.of());
        var target =
                pending.stream()
                        .filter(value -> value.attempt().equals(attempt))
                        .findFirst()
                        .orElseThrow();
        var proofs = new ArrayList<>(stopProofs.getOrDefault(id, List.of()));
        proofs.add(RevokedDispatchCheckpoint.resolved(target, epoch));
        stopProofs.put(id, List.copyOf(proofs));
        pendingDispatches.put(id, pending.stream().filter(value -> value != target).toList());
    }

    List<PreparedEvolution> stoppingHolds() {
        return active.values().stream()
                .map(Entry::prepared)
                .filter(hold -> hold.stopPhase() == PreparedEvolution.StopPhase.STOPPING)
                .toList();
    }

    void recordStopping(
            UUID token,
            List<HoldCheckpoint.StopProof> confirmed,
            List<StopRecoveryCheckpoint.Target> pending) {
        recordStopping(token, confirmed, pending, List.of());
    }

    void recordStopping(
            UUID token,
            List<HoldCheckpoint.StopProof> confirmed,
            List<StopRecoveryCheckpoint.Target> pending,
            List<RevokedDispatchCheckpoint.Target> revoking) {
        var entry = active.get(token);
        if (entry == null || entry.prepared().stopPhase() != PreparedEvolution.StopPhase.STOPPING)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        stopProofs.put(issueId(token), List.copyOf(confirmed));
        pendingStops.put(issueId(token), List.copyOf(pending));
        if (revoking.isEmpty()) pendingDispatches.remove(issueId(token));
        else pendingDispatches.put(issueId(token), List.copyOf(revoking));
        recordAliases(
                token,
                java.util.stream.Stream.of(
                                confirmed.stream().map(HoldCheckpoint.StopProof::attempt),
                                pending.stream().map(StopRecoveryCheckpoint.Target::attempt),
                                revoking.stream().map(RevokedDispatchCheckpoint.Target::attempt))
                        .flatMap(stream -> stream)
                        .toList());
    }

    private void recordAliases(UUID token, List<AttemptIdentity> targets) {
        var aliases = new LinkedHashMap<AttemptIdentity, AttemptIdentity>();
        for (var metadata : issues.get(issueId(token)).stopped().values())
            if (!targets.contains(metadata))
                targets.stream()
                        .filter(
                                execution ->
                                        execution.ownerEpoch() < metadata.ownerEpoch()
                                                && CheckpointValues.owned(
                                                                execution, metadata.ownerEpoch())
                                                        .equals(metadata))
                        .max(Comparator.comparingLong(AttemptIdentity::ownerEpoch))
                        .ifPresent(execution -> aliases.put(metadata, execution));
        if (aliases.isEmpty()) stopAliases.remove(issueId(token));
        else stopAliases.put(issueId(token), Map.copyOf(aliases));
    }

    void resolveStopping(UUID token, AttemptIdentity attempt, long epoch) {
        var id = issueId(token);
        var pending = pendingStops.getOrDefault(id, List.of());
        var target =
                pending.stream()
                        .filter(value -> value.attempt().equals(attempt))
                        .findFirst()
                        .orElseThrow();
        var proofs = new ArrayList<>(stopProofs.getOrDefault(id, List.of()));
        proofs.add(StopRecoveryCheckpoint.resolved(target, epoch));
        stopProofs.put(id, List.copyOf(proofs));
        pendingStops.put(id, pending.stream().filter(value -> value != target).toList());
    }

    PreparedEvolution confirmRestored(UUID token, ScopeTopologySnapshot topology) {
        if (!pendingStops.getOrDefault(issueId(token), List.of()).isEmpty()
                || !pendingDispatches.getOrDefault(issueId(token), List.of()).isEmpty())
            throw rejected(GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
        var prepared = confirm(token, topology);
        pendingStops.remove(issueId(token));
        pendingDispatches.remove(issueId(token));
        return prepared;
    }

    Optional<ScopeTopologySnapshot.Barrier> barrier(UUID id) {
        return Optional.ofNullable(barriers.get(id)).map(Barrier::snapshot);
    }

    long issuedCount() {
        return issued;
    }

    List<HoldCheckpoint.Issue> issuanceHistory() {
        return List.copyOf(issues.values());
    }

    UUID issueId(UUID token) {
        return origins.getOrDefault(token, token);
    }

    UUID liveToken(UUID issueId, AttemptIdentity source) {
        return active.values().stream()
                .map(Entry::prepared)
                .filter(
                        hold ->
                                issueId(hold.leaseId()).equals(issueId)
                                        && hold.owner().equals(source))
                .map(PreparedEvolution::leaseId)
                .findFirst()
                .orElseThrow(
                        () -> CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY));
    }

    Values checkpoint(Instant wall, long now) {
        var live = new ArrayList<HoldCheckpoint.Live>();
        active.forEach(
                (id, entry) -> {
                    var prepared = entry.prepared();
                    var issue = issues.get(issueId(id));
                    var proofs = stopProofs.getOrDefault(issue.leaseId(), List.of());
                    var pending = pendingStops.getOrDefault(issue.leaseId(), List.of());
                    var revoking = pendingDispatches.getOrDefault(issue.leaseId(), List.of());
                    var targets =
                            java.util.stream.Stream.of(
                                            proofs.stream().map(HoldCheckpoint.StopProof::attempt),
                                            pending.stream()
                                                    .map(StopRecoveryCheckpoint.Target::attempt),
                                            revoking.stream()
                                                    .map(RevokedDispatchCheckpoint.Target::attempt))
                                    .flatMap(value -> value)
                                    .collect(java.util.stream.Collectors.toSet());
                    var aliases = stopAliases.getOrDefault(issue.leaseId(), Map.of());
                    var covered = new HashSet<>(targets);
                    covered.addAll(aliases.keySet());
                    if (prepared.stopPhase() == PreparedEvolution.StopPhase.STOPPING
                                    && !(issue.kind() == HoldCheckpoint.Kind.DISPATCH
                                                    ? pendingDispatches
                                                    : pendingStops)
                                            .containsKey(issue.leaseId())
                            || prepared.stopPhase() != PreparedEvolution.StopPhase.NONE
                                    && !covered.containsAll(issue.stopped().values()))
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
                    live.add(
                            new HoldCheckpoint.Live(
                                    issueId(id),
                                    id,
                                    Optional.of(prepared.owner()),
                                    prepared.topologyRevision(),
                                    prepared.expiresAt(),
                                    entry.deadline().checkpoint(wall, now),
                                    prepared.stopPhase(),
                                    proofs,
                                    pending,
                                    aliases,
                                    revoking));
                });
        barriers.forEach(
                (id, barrier) ->
                        live.add(
                                new HoldCheckpoint.Live(
                                        issueId(id),
                                        id,
                                        Optional.empty(),
                                        issues.get(issueId(id)).topologyRevision(),
                                        barrier.snapshot().expiresAt(),
                                        barrier.deadline().checkpoint(wall, now))));
        if (issues.values().stream().filter(issue -> !issue.closed()).count() != live.size())
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        return HoldCheckpoint.encode(new HoldCheckpoint.Image(issuanceHistory(), live));
    }

    Values closedCheckpoint() {
        if (!active.isEmpty() || !barriers.isEmpty() || issued != issues.size())
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        return HoldCheckpoint.encodeClosed(issuanceHistory());
    }

    static EvolutionHolds restoreClosed(Values data) {
        var restored = new EvolutionHolds();
        for (var issue : HoldCheckpoint.decodeClosed(data))
            restored.issues.put(issue.leaseId(), issue);
        restored.issued = restored.issues.size();
        restored.sequence = 2 * restored.issued;
        return restored;
    }

    static EvolutionHolds restore(Values data) {
        var image = HoldCheckpoint.decode(data);
        var restored = new EvolutionHolds();
        image.issues().forEach(issue -> restored.issues.put(issue.leaseId(), issue));
        restored.issued = image.issues().size();
        restored.sequence =
                restored.issued
                        + image.issues().stream().filter(HoldCheckpoint.Issue::closed).count();
        restored.pendingLive = image.live();
        image.live().stream()
                .filter(live -> !live.stopProofs().isEmpty())
                .forEach(live -> restored.stopProofs.put(live.issueId(), live.stopProofs()));
        image.live().stream()
                .filter(live -> !live.stopAliases().isEmpty())
                .forEach(live -> restored.stopAliases.put(live.issueId(), live.stopAliases()));
        image.live().stream()
                .filter(live -> live.stopPhase() == PreparedEvolution.StopPhase.STOPPING)
                .forEach(
                        live -> {
                            if (!live.pendingDispatches().isEmpty())
                                restored.pendingDispatches.put(
                                        live.issueId(), live.pendingDispatches());
                            if (image.issues().stream()
                                            .anyMatch(
                                                    issue ->
                                                            issue.leaseId().equals(live.issueId())
                                                                    && issue.kind()
                                                                            == HoldCheckpoint.Kind
                                                                                    .STOP)
                                    || !live.pendingStops().isEmpty()
                                    || live.pendingDispatches().isEmpty())
                                restored.pendingStops.put(live.issueId(), live.pendingStops());
                        });
        return restored;
    }

    void restoreLive(
            Map<String, ExecutionCoordinator> scopes,
            long savedEpoch,
            long savedRevision,
            long epoch,
            Instant savedAt,
            Instant wall,
            long now) {
        var oldTokens =
                pendingLive.stream()
                        .map(HoldCheckpoint.Live::leaseId)
                        .collect(java.util.stream.Collectors.toSet());
        var previousTokens = new HashMap<UUID, UUID>();
        for (var live : pendingLive) {
            var issue = issues.get(live.issueId());
            var scope = scopes.get(issue.controller().path());
            if (scope == null || live.topologyRevision() > scope.topologyRevision())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            var topology = scope.index().topologySnapshot();
            var members = new LinkedHashMap<String, ScopeTopologySnapshot.Instance>();
            issue.members()
                    .forEach(
                            (name, member) -> {
                                var current = topology.active().get(name);
                                var stopped = issue.stopped().get(name);
                                if (issue.kind() == HoldCheckpoint.Kind.DISPATCH
                                        && stopped != null
                                        && (stopped.number() != 1
                                                || current == null
                                                || current.node().attemptsStarted() != 1
                                                || live.stopPhase()
                                                                == PreparedEvolution.StopPhase
                                                                        .STOPPING
                                                        && (current.node().state()
                                                                        != NodeState.QUEUED
                                                                || current.node()
                                                                                .latestAttempt()
                                                                                .orElseThrow()
                                                                                .state()
                                                                        != AttemptState.QUEUED)))
                                    throw CheckpointValues.invalid(
                                            InvalidCheckpointException.Reason.STATE);
                                if (current == null
                                        || !current.instanceId().equals(member.instanceId())
                                        || current.declarationIndex() != member.declarationIndex()
                                        || !current.node().identity().equals(member.node())
                                        || (stopped == null
                                                ? current.node().attemptsStarted() != 0
                                                        || current.node().state()
                                                                        != NodeState.PENDING
                                                                && current.node().state()
                                                                        != NodeState.READY
                                                : current.node()
                                                                .latestAttempt()
                                                                .filter(
                                                                        attempt ->
                                                                                attempt.identity()
                                                                                        .equals(
                                                                                                stopped))
                                                                .isEmpty()
                                                        || (live.stopPhase()
                                                                        == PreparedEvolution
                                                                                .StopPhase.CONFIRMED
                                                                ? current.node().state()
                                                                                != NodeState
                                                                                        .CANCELLED
                                                                        || !confirmedAttemptState(
                                                                                current.node(),
                                                                                stopped,
                                                                                live)
                                                                : live.stopPhase()
                                                                                != PreparedEvolution
                                                                                        .StopPhase
                                                                                        .STOPPING
                                                                        || !scope.stoppingAttempt(
                                                                                        name)
                                                                                .equals(
                                                                                        Optional.of(
                                                                                                stopped)))))
                                    throw CheckpointValues.invalid(
                                            InvalidCheckpointException.Reason.STATE);
                                members.put(name, current);
                            });
            var data = live.deadline();
            if (!CheckpointValues.text(data, "savedAt").equals(savedAt.toString())
                    || !CheckpointValues.flag(data, "limited")
                    || CheckpointValues.number(data, "remainingNanos") > issue.ttlNanos()
                    || live.expiresAt().isAfter(savedAt.plusNanos(issue.ttlNanos())))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            var deadline = DeadlineBudget.restore(data, wall, now, System::nanoTime);
            if (CheckpointValues.list(data, "expiresAt").stream()
                    .map(value -> Instant.parse((String) value))
                    .anyMatch(value -> value.isAfter(savedAt.plusNanos(issue.ttlNanos()))))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            UUID token;
            do {
                token = UUID.randomUUID();
            } while (issues.containsKey(token)
                    || oldTokens.contains(token)
                    || origins.containsKey(token));
            if (live.owner().isPresent()) {
                var source = live.owner().orElseThrow();
                var owner = CheckpointValues.owned(source, epoch);
                var state = scope.nodeSnapshot(source.node().nodeId());
                if (source.ownerEpoch() != savedEpoch
                        || source.createdRevision() > savedRevision
                        || !scope.attempt(source.node().nodeId()).equals(Optional.of(owner))
                        || state.state() != NodeState.RUNNING
                                && state.state() != NodeState.ASYNC_WAIT
                                && state.state() != NodeState.CHILD_WAIT
                                && state.state() != NodeState.WAITING_EVENT)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                var prepared =
                        new PreparedEvolution(
                                token,
                                owner,
                                live.topologyRevision(),
                                live.expiresAt(),
                                members,
                                issue.region(),
                                live.stopPhase(),
                                issue.stopped());
                active.put(token, new Entry(prepared, deadline));
            } else {
                var region = scope.graph().evolutionRegions().get(issue.region().orElseThrow());
                var controller = scope.nodeSnapshot(issue.controller().nodeId());
                if (region == null
                        || !controller.identity().equals(issue.controller())
                        || controller.state().terminal())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
                barriers.put(
                        token,
                        new Barrier(
                                new ScopeTopologySnapshot.Barrier(
                                        token, region, issue.controller(), live.expiresAt()),
                                deadline));
            }
            origins.put(token, issue.leaseId());
            previousTokens.put(token, live.leaseId());
        }
        for (var scope : scopes.values()) {
            var restoredHolds = new LinkedHashMap<UUID, PreparedEvolution>();
            active.forEach(
                    (id, entry) -> {
                        if (entry.prepared()
                                .owner()
                                .node()
                                .path()
                                .equals(scope.index().topologySnapshot().path()))
                            restoredHolds.put(id, entry.prepared());
                    });
            var restoredBarriers = new LinkedHashMap<UUID, ScopeTopologySnapshot.Barrier>();
            barriers.forEach(
                    (id, entry) -> {
                        if (entry.snapshot()
                                .controller()
                                .path()
                                .equals(scope.index().topologySnapshot().path()))
                            restoredBarriers.put(id, entry.snapshot());
                    });
            scope.restoreHoldProtection(restoredHolds, restoredBarriers, previousTokens);
        }
        pendingLive = List.of();
    }

    private static boolean confirmedAttemptState(
            NodeSnapshot node, AttemptIdentity stopped, HoldCheckpoint.Live live) {
        var state = node.latestAttempt().orElseThrow().state();
        return state == AttemptState.CANCELLED
                || live.stopAliases().containsKey(stopped)
                        && (state == AttemptState.FAILED || state == AttemptState.TIMED_OUT);
    }

    List<UUID> expired(Instant wall) {
        var result = new ArrayList<UUID>();
        active.forEach(
                (id, entry) -> {
                    if (entry.expired(wall)) result.add(id);
                });
        barriers.forEach(
                (id, barrier) -> {
                    if (barrier.expired(wall)) result.add(id);
                });
        return result;
    }

    Optional<DeadlineBudget> deadline(UUID id) {
        return Optional.ofNullable(
                active.containsKey(id)
                        ? active.get(id).deadline()
                        : barriers.containsKey(id) ? barriers.get(id).deadline() : null);
    }

    boolean expired(UUID id, Instant wall) {
        return active.containsKey(id)
                ? active.get(id).expired(wall)
                : barriers.containsKey(id) && barriers.get(id).expired(wall);
    }

    List<PreparedEvolution> owned(AttemptIdentity source) {
        return active.isEmpty()
                ? List.of()
                : active.values().stream()
                        .map(Entry::prepared)
                        .filter(hold -> hold.owner().equals(source))
                        .toList();
    }

    Optional<PreparedEvolution> remove(UUID id) {
        var entry = active.remove(id);
        if (entry != null) closeIssue(id);
        return entry == null ? Optional.empty() : Optional.of(entry.prepared());
    }

    Optional<ScopeTopologySnapshot.Barrier> removeBarrier(UUID id) {
        var barrier = barriers.remove(id);
        if (barrier != null) closeIssue(id);
        return barrier == null ? Optional.empty() : Optional.of(barrier.snapshot());
    }

    List<UUID> controlledBarriers(NodeIdentity controller) {
        return barriers.isEmpty()
                ? List.of()
                : barriers.values().stream()
                        .map(Barrier::snapshot)
                        .filter(barrier -> barrier.controller().equals(controller))
                        .map(ScopeTopologySnapshot.Barrier::leaseId)
                        .toList();
    }

    private void closeIssue(UUID id) {
        var origin = issueId(id);
        origins.remove(id);
        stopProofs.remove(origin);
        stopAliases.remove(origin);
        pendingStops.remove(origin);
        pendingDispatches.remove(origin);
        var issue = issues.get(origin);
        if (issue == null || issue.closed())
            throw new IllegalStateException("Missing active hold issuance");
        issues.put(origin, issue.close(++sequence));
    }

    void clear() {
        active.keySet().forEach(this::closeIssue);
        barriers.keySet().forEach(this::closeIssue);
        active.clear();
        barriers.clear();
    }

    Entry require(UUID id, AttemptIdentity source, long revision, Instant wall) {
        var entry = active.get(id);
        if (entry == null || entry.expired(wall))
            throw rejected(GraphEvolutionException.Reason.HOLD_EXPIRED);
        if (!entry.prepared().owner().equals(source))
            throw rejected(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
        if (entry.prepared().topologyRevision() != revision)
            throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
        if (entry.prepared().stopPhase() == PreparedEvolution.StopPhase.STOPPING)
            throw rejected(GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
        return entry;
    }

    void validatePatch(
            UUID id, AttemptIdentity source, RuntimeTopology.Change change, Instant wall) {
        Entry own = null;
        if (id != null) {
            own = require(id, source, change.before().revision(), wall);
            for (String changed : change.changed())
                if (change.before().nodes().containsKey(changed)
                        && !own.prepared().members().containsKey(changed))
                    throw rejected(GraphEvolutionException.Reason.INVALID_BOUNDARY);
            for (var member : own.prepared().members().entrySet()) {
                var current = change.before().nodes().get(member.getKey());
                if (current == null || !current.instanceId().equals(member.getValue().instanceId()))
                    throw rejected(GraphEvolutionException.Reason.REVISION_CONFLICT);
            }
        }
        for (var entry : active.values())
            if (entry != own && entry.prepared().owner().node().path().equals(source.node().path()))
                for (String changed : change.changed())
                    if (entry.prepared().members().containsKey(changed))
                        throw rejected(GraphEvolutionException.Reason.HOLD_CONFLICT);
        for (var barrier : barriers.values())
            if (barrier.snapshot().controller().path().equals(source.node().path()))
                for (String changed : change.changed())
                    if (barrier.snapshot().region().members().contains(changed)
                            || barrier.snapshot().controller().nodeId().equals(changed))
                        throw rejected(GraphEvolutionException.Reason.HOLD_CONFLICT);
    }

    private static GraphEvolutionException rejected(GraphEvolutionException.Reason reason) {
        return new GraphEvolutionException(reason);
    }
}
