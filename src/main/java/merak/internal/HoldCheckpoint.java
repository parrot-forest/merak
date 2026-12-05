package merak.internal;

import merak.api.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 租约签发的纯数据档案；关闭后仍保存累计准入事实，不保存任务或执行许可。 */
final class HoldCheckpoint {
    record StopProof(AttemptIdentity attempt, String dispatchState, Values confirmation) {
        StopProof {
            Objects.requireNonNull(attempt);
            DispatchGate.State.valueOf(dispatchState);
            confirmation = JsonConfiguration.freeze(confirmation);
            if (RevokedDispatchCheckpoint.recovered(confirmation))
                RevokedDispatchCheckpoint.validateResolved(confirmation, attempt, dispatchState);
            else if (StopRecoveryCheckpoint.recovered(confirmation))
                StopRecoveryCheckpoint.validateResolved(confirmation, attempt, dispatchState);
            else {
                AttemptStopProof.validateCheckpoint(confirmation);
                if ((dispatchState.equals("ISSUED") || dispatchState.equals("REVOKED"))
                        && !CheckpointValues.list(confirmation, "operations").isEmpty())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            }
        }
    }

    record Live(
            UUID issueId,
            UUID leaseId,
            Optional<AttemptIdentity> owner,
            long topologyRevision,
            java.time.Instant expiresAt,
            Values deadline,
            PreparedEvolution.StopPhase stopPhase,
            List<StopProof> stopProofs,
            List<StopRecoveryCheckpoint.Target> pendingStops,
            Map<AttemptIdentity, AttemptIdentity> stopAliases,
            List<RevokedDispatchCheckpoint.Target> pendingDispatches) {
        Live {
            Objects.requireNonNull(issueId);
            Objects.requireNonNull(leaseId);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(expiresAt);
            Objects.requireNonNull(stopPhase);
            deadline = JsonConfiguration.freeze(deadline);
            stopProofs = List.copyOf(stopProofs);
            pendingStops = List.copyOf(pendingStops);
            stopAliases = Collections.unmodifiableMap(new LinkedHashMap<>(stopAliases));
            pendingDispatches = List.copyOf(pendingDispatches);
            if (topologyRevision < 0)
                throw new IllegalArgumentException("Invalid live hold revision");
        }

        Live(
                UUID issueId,
                UUID leaseId,
                Optional<AttemptIdentity> owner,
                long topologyRevision,
                java.time.Instant expiresAt,
                Values deadline,
                PreparedEvolution.StopPhase phase,
                List<StopProof> proofs,
                List<StopRecoveryCheckpoint.Target> pending,
                Map<AttemptIdentity, AttemptIdentity> aliases) {
            this(
                    issueId,
                    leaseId,
                    owner,
                    topologyRevision,
                    expiresAt,
                    deadline,
                    phase,
                    proofs,
                    pending,
                    aliases,
                    List.of());
        }

        Live(
                UUID issueId,
                UUID leaseId,
                Optional<AttemptIdentity> owner,
                long topologyRevision,
                java.time.Instant expiresAt,
                Values deadline,
                PreparedEvolution.StopPhase phase,
                List<StopProof> proofs,
                List<StopRecoveryCheckpoint.Target> pending) {
            this(
                    issueId,
                    leaseId,
                    owner,
                    topologyRevision,
                    expiresAt,
                    deadline,
                    phase,
                    proofs,
                    pending,
                    Map.of());
        }

        Live(
                UUID issueId,
                UUID leaseId,
                Optional<AttemptIdentity> owner,
                long topologyRevision,
                java.time.Instant expiresAt,
                Values deadline,
                PreparedEvolution.StopPhase phase,
                List<StopProof> proofs) {
            this(
                    issueId,
                    leaseId,
                    owner,
                    topologyRevision,
                    expiresAt,
                    deadline,
                    phase,
                    proofs,
                    List.of());
        }

        Live(
                UUID issueId,
                UUID leaseId,
                Optional<AttemptIdentity> owner,
                long topologyRevision,
                java.time.Instant expiresAt,
                Values deadline) {
            this(
                    issueId,
                    leaseId,
                    owner,
                    topologyRevision,
                    expiresAt,
                    deadline,
                    PreparedEvolution.StopPhase.NONE,
                    List.of());
        }
    }

    record Image(List<Issue> issues, List<Live> live) {
        Image {
            issues = List.copyOf(issues);
            live = List.copyOf(live);
        }
    }

    enum Kind {
        PREPARE,
        STOP,
        DISPATCH,
        REGION
    }

    record Member(UUID instanceId, long declarationIndex, NodeIdentity node) {
        Member {
            Objects.requireNonNull(instanceId);
            Objects.requireNonNull(node);
            if (declarationIndex < 0) throw new IllegalArgumentException("Invalid hold member");
        }
    }

    record Issue(
            long ordinal,
            long batchEnd,
            int admittedActive,
            UUID leaseId,
            NodeIdentity controller,
            Optional<AttemptIdentity> owner,
            long topologyRevision,
            long ttlNanos,
            Optional<String> region,
            Map<String, Member> members,
            Map<String, AttemptIdentity> stopped,
            Kind kind,
            long openedAt,
            long closedAt,
            Set<UUID> replaced) {
        Issue {
            Objects.requireNonNull(leaseId);
            Objects.requireNonNull(controller);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(region);
            Objects.requireNonNull(kind);
            members = ordered(members);
            stopped = ordered(stopped);
            replaced = Set.copyOf(replaced);
            if (ordinal < 1
                    || batchEnd < ordinal
                    || admittedActive < 1
                    || topologyRevision < 0
                    || ttlNanos < 1
                    || ttlNanos > java.time.Duration.ofHours(1).toNanos()
                    || members.isEmpty()
                    || members.size() > 10_000
                    || members.containsKey(controller.nodeId())
                    || (kind == Kind.REGION) != region.isPresent()
                    || (kind == Kind.REGION) != owner.isEmpty()
                    || (kind == Kind.STOP || kind == Kind.DISPATCH) != !stopped.isEmpty()
                    || kind != Kind.REGION && batchEnd != ordinal
                    || owner.filter(attempt -> !attempt.node().equals(controller)).isPresent()
                    || openedAt < 1
                    || closedAt < 0
                    || closedAt != 0 && closedAt <= openedAt
                    || !replaced.isEmpty() && kind != Kind.STOP && kind != Kind.DISPATCH
                    || replaced.contains(leaseId))
                throw new IllegalArgumentException("Invalid hold issuance");
            region.ifPresent(
                    name -> {
                        if (name.length() > 256 || !name.matches("[A-Za-z0-9_.-]+"))
                            throw new IllegalArgumentException("Invalid hold region");
                    });
            for (var entry : members.entrySet()) {
                var node = entry.getValue().node();
                if (!entry.getKey().equals(node.nodeId())
                        || !node.runId().equals(controller.runId())
                        || !node.path().equals(controller.path())
                        || node.iteration() != controller.iteration())
                    throw new IllegalArgumentException("Wrong hold scope");
            }
            for (var entry : stopped.entrySet())
                if (!members.containsKey(entry.getKey())
                        || !members.get(entry.getKey()).node().equals(entry.getValue().node()))
                    throw new IllegalArgumentException("Wrong stopped hold member");
        }

        boolean closed() {
            return closedAt != 0;
        }

        Issue close(long sequence) {
            return new Issue(
                    ordinal,
                    batchEnd,
                    admittedActive,
                    leaseId,
                    controller,
                    owner,
                    topologyRevision,
                    ttlNanos,
                    region,
                    members,
                    stopped,
                    kind,
                    openedAt,
                    sequence,
                    replaced);
        }
    }

    static Map<String, Member> members(Map<String, ScopeTopologySnapshot.Instance> instances) {
        var result = new LinkedHashMap<String, Member>();
        instances.forEach(
                (name, instance) ->
                        result.put(
                                name,
                                new Member(
                                        instance.instanceId(),
                                        instance.declarationIndex(),
                                        instance.node().identity())));
        return result;
    }

    static boolean stoppable(merak.graph.ActorAgentGraph.Node node) {
        for (var factory : node.pipeline())
            if (!(factory instanceof merak.graph.TaskBinding binding)
                    || binding.descriptor().isEmpty()
                    || binding.descriptor().orElseThrow().effect()
                                    != merak.graph.TaskDescriptor.Effect.PURE
                            && binding.descriptor().orElseThrow().effect()
                                    != merak.graph.TaskDescriptor.Effect.READ_ONLY
                            && !(binding.descriptor().orElseThrow().effect()
                                            == merak.graph.TaskDescriptor.Effect.WRITE
                                    && binding.descriptor().orElseThrow().stopContract()
                                            == merak.graph.TaskDescriptor.StopContract
                                                    .CANCEL_ACK_NO_EFFECT)) return false;
        return true;
    }

    static Values encodeClosed(List<Issue> issues) {
        if (issues.stream().anyMatch(issue -> !issue.closed()))
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        return encodeHistory(issues);
    }

    static Values encode(Image image) {
        if (image.live().isEmpty()) return encodeClosed(image.issues());
        boolean stopped =
                image.live().stream()
                        .anyMatch(live -> live.stopPhase() != PreparedEvolution.StopPhase.NONE);
        boolean pending =
                image.live().stream()
                        .anyMatch(
                                live ->
                                        live.stopPhase() == PreparedEvolution.StopPhase.STOPPING
                                                || live.stopProofs().stream()
                                                        .anyMatch(
                                                                proof ->
                                                                        StopRecoveryCheckpoint
                                                                                .recovered(
                                                                                        proof
                                                                                                .confirmation())));
        boolean aliases = image.live().stream().anyMatch(live -> !live.stopAliases().isEmpty());
        boolean dispatch =
                image.issues().stream()
                        .anyMatch(issue -> !issue.closed() && issue.kind() == Kind.DISPATCH);
        boolean revoked =
                image.live().stream()
                        .anyMatch(
                                live ->
                                        !live.pendingDispatches().isEmpty()
                                                || live.stopProofs().stream()
                                                        .anyMatch(
                                                                proof ->
                                                                        RevokedDispatchCheckpoint
                                                                                .recovered(
                                                                                        proof
                                                                                                .confirmation())));
        boolean execution = image.live().stream().anyMatch(HoldCheckpoint::executionRecovery);
        boolean ordinaryRevocation = ordinaryRevocation(image.issues(), image.live());
        var data = new LinkedHashMap<>(encodeHistory(image.issues()).asMap());
        data.put(
                "formatVersion",
                ordinaryRevocation
                        ? 9
                        : execution
                                ? 8
                                : revoked
                                        ? 7
                                        : dispatch
                                                ? 6
                                                : aliases ? 5 : pending ? 4 : stopped ? 3 : 2);
        data.put(
                "active",
                image.live().stream()
                        .map(
                                live -> {
                                    var row =
                                            new LinkedHashMap<String, Object>(
                                                    Map.of(
                                                            "issueId",
                                                            live.issueId().toString(),
                                                            "leaseId",
                                                            live.leaseId().toString(),
                                                            "owner",
                                                            live
                                                                    .owner()
                                                                    .map(CheckpointValues::attempt)
                                                                    .stream()
                                                                    .toList(),
                                                            "topologyRevision",
                                                            live.topologyRevision(),
                                                            "expiresAt",
                                                            live.expiresAt().toString(),
                                                            "deadline",
                                                            live.deadline().asMap()));
                                    if (stopped) {
                                        row.put("stopPhase", live.stopPhase().name());
                                        row.put(
                                                "stopTargets",
                                                java.util.stream.Stream.of(
                                                                live.stopProofs().stream()
                                                                        .map(StopProof::attempt),
                                                                live.pendingStops().stream()
                                                                        .map(
                                                                                StopRecoveryCheckpoint
                                                                                                .Target
                                                                                        ::attempt),
                                                                live.pendingDispatches().stream()
                                                                        .map(
                                                                                RevokedDispatchCheckpoint
                                                                                                .Target
                                                                                        ::attempt))
                                                        .flatMap(value -> value)
                                                        .map(CheckpointValues::attempt)
                                                        .toList());
                                        row.put(
                                                "stopProofs",
                                                live.stopProofs().stream()
                                                        .map(
                                                                proof ->
                                                                        Map.of(
                                                                                "attempt",
                                                                                attempt(
                                                                                        proof
                                                                                                .attempt()),
                                                                                "dispatchState",
                                                                                proof
                                                                                        .dispatchState(),
                                                                                "confirmation",
                                                                                proof.confirmation()
                                                                                        .asMap()))
                                                        .toList());
                                    }
                                    if (pending || aliases || dispatch || revoked || execution)
                                        row.put(
                                                "stopPending",
                                                live.pendingStops().stream()
                                                        .map(
                                                                target ->
                                                                        StopRecoveryCheckpoint
                                                                                .encode(target)
                                                                                .asMap())
                                                        .toList());
                                    if (aliases || dispatch || revoked || execution)
                                        row.put(
                                                "stopAliases",
                                                live.stopAliases().entrySet().stream()
                                                        .map(
                                                                entry ->
                                                                        Map.of(
                                                                                "metadata",
                                                                                attempt(
                                                                                        entry
                                                                                                .getKey()),
                                                                                "execution",
                                                                                attempt(
                                                                                        entry
                                                                                                .getValue())))
                                                        .toList());
                                    if (revoked || execution)
                                        row.put(
                                                "dispatchPending",
                                                live.pendingDispatches().stream()
                                                        .map(
                                                                target ->
                                                                        RevokedDispatchCheckpoint
                                                                                .encode(target)
                                                                                .asMap())
                                                        .toList());
                                    return row;
                                })
                        .toList());
        return JsonConfiguration.freeze(Values.copyOf(data));
    }

    private static boolean executionRecovery(StopRecoveryCheckpoint.Target target) {
        return target.executionFence()
                || target.bindings().stream()
                        .anyMatch(StopRecoveryCheckpoint.Binding::executionFence);
    }

    private static boolean executionRecovery(Live live) {
        return live.pendingStops().stream().anyMatch(HoldCheckpoint::executionRecovery)
                || live.stopProofs().stream()
                        .filter(proof -> StopRecoveryCheckpoint.recovered(proof.confirmation()))
                        .anyMatch(
                                proof ->
                                        executionRecovery(
                                                StopRecoveryCheckpoint.validateResolved(
                                                        proof.confirmation(),
                                                        proof.attempt(),
                                                        proof.dispatchState())));
    }

    private static boolean ordinaryRevocation(List<Issue> issues, List<Live> live) {
        var ordinary =
                issues.stream()
                        .filter(issue -> issue.kind() == Kind.STOP)
                        .map(Issue::leaseId)
                        .collect(java.util.stream.Collectors.toSet());
        return live.stream()
                .filter(item -> ordinary.contains(item.issueId()))
                .anyMatch(
                        item ->
                                !item.pendingDispatches().isEmpty()
                                        || item.stopProofs().stream()
                                                .anyMatch(
                                                        proof ->
                                                                RevokedDispatchCheckpoint.recovered(
                                                                        proof.confirmation())));
    }

    private static Values encodeHistory(List<Issue> issues) {
        return JsonConfiguration.freeze(
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                1,
                                "issued",
                                issues.size(),
                                "issues",
                                issues.stream()
                                        .map(
                                                issue -> {
                                                    var members =
                                                            new LinkedHashMap<String, Object>();
                                                    issue.members()
                                                            .forEach(
                                                                    (name, member) ->
                                                                            members.put(
                                                                                    name,
                                                                                    Map.of(
                                                                                            "instanceId",
                                                                                            member.instanceId()
                                                                                                    .toString(),
                                                                                            "declarationIndex",
                                                                                            member
                                                                                                    .declarationIndex(),
                                                                                            "node",
                                                                                            node(
                                                                                                    member
                                                                                                            .node()))));
                                                    var stopped =
                                                            new LinkedHashMap<String, Object>();
                                                    issue.stopped()
                                                            .forEach(
                                                                    (name, source) ->
                                                                            stopped.put(
                                                                                    name,
                                                                                    attempt(
                                                                                            source)));
                                                    return Map.ofEntries(
                                                            Map.entry("ordinal", issue.ordinal()),
                                                            Map.entry("batchEnd", issue.batchEnd()),
                                                            Map.entry(
                                                                    "admittedActive",
                                                                    issue.admittedActive()),
                                                            Map.entry(
                                                                    "leaseId",
                                                                    issue.leaseId().toString()),
                                                            Map.entry(
                                                                    "controller",
                                                                    node(issue.controller())),
                                                            Map.entry(
                                                                    "owner",
                                                                    issue
                                                                            .owner()
                                                                            .map(
                                                                                    CheckpointValues
                                                                                            ::attempt)
                                                                            .stream()
                                                                            .toList()),
                                                            Map.entry(
                                                                    "topologyRevision",
                                                                    issue.topologyRevision()),
                                                            Map.entry("ttlNanos", issue.ttlNanos()),
                                                            Map.entry(
                                                                    "region",
                                                                    issue.region().stream()
                                                                            .toList()),
                                                            Map.entry("members", members),
                                                            Map.entry("stopped", stopped),
                                                            Map.entry("kind", issue.kind().name()),
                                                            Map.entry("openedAt", issue.openedAt()),
                                                            Map.entry("closedAt", issue.closedAt()),
                                                            Map.entry(
                                                                    "replaced",
                                                                    issue.replaced().stream()
                                                                            .map(UUID::toString)
                                                                            .sorted()
                                                                            .toList()));
                                                })
                                        .toList())));
    }

    static List<Issue> decodeClosed(Values raw) {
        if (number(raw, "formatVersion") != 1)
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return decode(raw).issues();
    }

    static Image decode(Values raw) {
        try {
            var data = JsonConfiguration.freeze(raw);
            long version = number(data, "formatVersion");
            if (version == 1) fields(data, "formatVersion", "issued", "issues");
            else if (version >= 2 && version <= 9)
                fields(data, "formatVersion", "issued", "issues", "active");
            else throw invalid(InvalidCheckpointException.Reason.DATA);
            var rows = list(data, "issues");
            if (rows.size() != count(data, "issued") || rows.isEmpty())
                throw invalid(InvalidCheckpointException.Reason.STATE);
            var issues = new ArrayList<Issue>();
            var ids = new HashSet<UUID>();
            for (var value : rows) {
                var row = object(value);
                fields(
                        row,
                        "ordinal",
                        "batchEnd",
                        "admittedActive",
                        "leaseId",
                        "controller",
                        "owner",
                        "topologyRevision",
                        "ttlNanos",
                        "region",
                        "members",
                        "stopped",
                        "kind",
                        "openedAt",
                        "closedAt",
                        "replaced");
                var owners = list(row, "owner");
                var regions = list(row, "region");
                if (owners.size() > 1 || regions.size() > 1)
                    throw invalid(InvalidCheckpointException.Reason.DATA);
                var members = new LinkedHashMap<String, Member>();
                object(get(row, "members"))
                        .asMap()
                        .forEach(
                                (name, member) -> {
                                    var fields = object(member);
                                    fields(fields, "instanceId", "declarationIndex", "node");
                                    members.put(
                                            name,
                                            new Member(
                                                    UUID.fromString(text(fields, "instanceId")),
                                                    number(fields, "declarationIndex"),
                                                    node(get(fields, "node"))));
                                });
                var stopped = new LinkedHashMap<String, AttemptIdentity>();
                object(get(row, "stopped"))
                        .asMap()
                        .forEach((name, source) -> stopped.put(name, attempt(source)));
                var replaced = new HashSet<UUID>();
                for (var id : list(row, "replaced"))
                    if (!replaced.add(UUID.fromString((String) id)))
                        throw invalid(InvalidCheckpointException.Reason.STATE);
                var issue =
                        new Issue(
                                number(row, "ordinal"),
                                number(row, "batchEnd"),
                                count(row, "admittedActive"),
                                UUID.fromString(text(row, "leaseId")),
                                node(get(row, "controller")),
                                owners.isEmpty()
                                        ? Optional.empty()
                                        : Optional.of(attempt(owners.get(0))),
                                number(row, "topologyRevision"),
                                number(row, "ttlNanos"),
                                regions.isEmpty()
                                        ? Optional.empty()
                                        : Optional.of((String) regions.get(0)),
                                members,
                                stopped,
                                Kind.valueOf(text(row, "kind")),
                                number(row, "openedAt"),
                                number(row, "closedAt"),
                                replaced);
                if (issue.ordinal() != issues.size() + 1L
                        || issue.batchEnd() > rows.size()
                        || version == 1 && !issue.closed()
                        || !ids.add(issue.leaseId()))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                issues.add(issue);
            }
            validateLifecycle(issues);
            var live = new ArrayList<Live>();
            var liveIssues = new HashSet<UUID>();
            var tokens = new HashSet<UUID>();
            if (version >= 2) {
                for (var value : list(data, "active")) {
                    var row = object(value);
                    if (version == 2)
                        fields(
                                row,
                                "issueId",
                                "leaseId",
                                "owner",
                                "topologyRevision",
                                "expiresAt",
                                "deadline");
                    else if (version == 3)
                        fields(
                                row,
                                "issueId",
                                "leaseId",
                                "owner",
                                "topologyRevision",
                                "expiresAt",
                                "deadline",
                                "stopPhase",
                                "stopTargets",
                                "stopProofs");
                    else if (version == 4)
                        fields(
                                row,
                                "issueId",
                                "leaseId",
                                "owner",
                                "topologyRevision",
                                "expiresAt",
                                "deadline",
                                "stopPhase",
                                "stopTargets",
                                "stopProofs",
                                "stopPending");
                    else if (version < 7)
                        fields(
                                row,
                                "issueId",
                                "leaseId",
                                "owner",
                                "topologyRevision",
                                "expiresAt",
                                "deadline",
                                "stopPhase",
                                "stopTargets",
                                "stopProofs",
                                "stopPending",
                                "stopAliases");
                    else
                        fields(
                                row,
                                "issueId",
                                "leaseId",
                                "owner",
                                "topologyRevision",
                                "expiresAt",
                                "deadline",
                                "stopPhase",
                                "stopTargets",
                                "stopProofs",
                                "stopPending",
                                "stopAliases",
                                "dispatchPending");
                    var owners = list(row, "owner");
                    if (owners.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
                    var proofs = new ArrayList<StopProof>();
                    var proofIds = new HashSet<AttemptIdentity>();
                    if (version >= 3)
                        for (var proofValue : list(row, "stopProofs")) {
                            var proof = object(proofValue);
                            fields(proof, "attempt", "dispatchState", "confirmation");
                            var restored =
                                    new StopProof(
                                            attempt(get(proof, "attempt")),
                                            text(proof, "dispatchState"),
                                            object(get(proof, "confirmation")));
                            if (version < 4
                                    && StopRecoveryCheckpoint.recovered(restored.confirmation()))
                                throw invalid(InvalidCheckpointException.Reason.DATA);
                            if (version < 7
                                    && RevokedDispatchCheckpoint.recovered(restored.confirmation()))
                                throw invalid(InvalidCheckpointException.Reason.DATA);
                            if (version < 8
                                    && StopRecoveryCheckpoint.recovered(restored.confirmation())
                                    && executionRecovery(
                                            StopRecoveryCheckpoint.validateResolved(
                                                    restored.confirmation(),
                                                    restored.attempt(),
                                                    restored.dispatchState())))
                                throw invalid(InvalidCheckpointException.Reason.DATA);
                            if (!proofIds.add(restored.attempt()))
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                            proofs.add(restored);
                        }
                    var pendingStops = new ArrayList<StopRecoveryCheckpoint.Target>();
                    if (version >= 4)
                        for (var targetValue : list(row, "stopPending")) {
                            var target = StopRecoveryCheckpoint.decode(targetValue);
                            if (version < 8 && executionRecovery(target))
                                throw invalid(InvalidCheckpointException.Reason.DATA);
                            if (!proofIds.add(target.attempt()))
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                            pendingStops.add(target);
                        }
                    var pendingDispatches = new ArrayList<RevokedDispatchCheckpoint.Target>();
                    if (version >= 7)
                        for (var targetValue : list(row, "dispatchPending")) {
                            var target = RevokedDispatchCheckpoint.decode(targetValue);
                            if (!proofIds.add(target.attempt()))
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                            pendingDispatches.add(target);
                        }
                    if (version >= 3) {
                        var targets = new HashSet<AttemptIdentity>();
                        for (var target : list(row, "stopTargets"))
                            if (!targets.add(attempt(target)))
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                        if (!targets.equals(proofIds))
                            throw invalid(InvalidCheckpointException.Reason.STATE);
                    }
                    var aliases = new LinkedHashMap<AttemptIdentity, AttemptIdentity>();
                    if (version >= 5)
                        for (var rawAlias : list(row, "stopAliases")) {
                            var alias = object(rawAlias);
                            fields(alias, "metadata", "execution");
                            var metadata = attempt(get(alias, "metadata"));
                            var execution = attempt(get(alias, "execution"));
                            if (metadata.ownerEpoch() <= execution.ownerEpoch()
                                    || !owned(execution, metadata.ownerEpoch()).equals(metadata)
                                    || proofIds.contains(metadata)
                                    || !proofIds.contains(execution)
                                    || aliases.put(metadata, execution) != null)
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                        }
                    var item =
                            new Live(
                                    UUID.fromString(text(row, "issueId")),
                                    UUID.fromString(text(row, "leaseId")),
                                    owners.isEmpty()
                                            ? Optional.empty()
                                            : Optional.of(attempt(owners.get(0))),
                                    number(row, "topologyRevision"),
                                    java.time.Instant.parse(text(row, "expiresAt")),
                                    object(get(row, "deadline")),
                                    version == 2
                                            ? PreparedEvolution.StopPhase.NONE
                                            : PreparedEvolution.StopPhase.valueOf(
                                                    text(row, "stopPhase")),
                                    proofs,
                                    pendingStops,
                                    aliases,
                                    pendingDispatches);
                    var issue =
                            issues.stream()
                                    .filter(candidate -> candidate.leaseId().equals(item.issueId()))
                                    .findFirst()
                                    .orElseThrow(
                                            () ->
                                                    invalid(
                                                            InvalidCheckpointException.Reason
                                                                    .IDENTITY));
                    if (version < 9 && issue.kind() == Kind.STOP && !pendingDispatches.isEmpty())
                        throw invalid(InvalidCheckpointException.Reason.DATA);
                    var covered = new HashSet<>(proofIds);
                    covered.addAll(aliases.keySet());
                    boolean dispatch = issue.kind() == Kind.DISPATCH;
                    if (dispatch
                            && (version < 6
                                    || version == 6
                                            && item.stopPhase()
                                                    != PreparedEvolution.StopPhase.CONFIRMED
                                    || !pendingStops.isEmpty()
                                    || !aliases.isEmpty()
                                    || !proofIds.equals(new HashSet<>(issue.stopped().values()))
                                    || proofs.stream()
                                            .anyMatch(
                                                    proof ->
                                                            !proof.dispatchState().equals("REVOKED")
                                                                    || StopRecoveryCheckpoint
                                                                            .recovered(
                                                                                    proof
                                                                                            .confirmation()))))
                        throw invalid(InvalidCheckpointException.Reason.STATE);
                    if (!pendingDispatches.isEmpty()
                                    && (issue.kind() == Kind.REGION
                                            || item.stopPhase()
                                                    != PreparedEvolution.StopPhase.STOPPING)
                            || dispatch
                                    && item.stopPhase() == PreparedEvolution.StopPhase.STOPPING
                                    && pendingDispatches.isEmpty())
                        throw invalid(InvalidCheckpointException.Reason.STATE);
                    if (issue.closed()
                            || !liveIssues.add(item.issueId())
                            || !tokens.add(item.leaseId())
                            || (issue.kind() == Kind.STOP || dispatch)
                                    != (item.stopPhase() != PreparedEvolution.StopPhase.NONE)
                            || version < 4
                                    && item.stopPhase() == PreparedEvolution.StopPhase.STOPPING
                            || (item.stopPhase() == PreparedEvolution.StopPhase.NONE)
                                    != proofIds.isEmpty()
                            || item.stopPhase() != PreparedEvolution.StopPhase.STOPPING
                                    && !pendingStops.isEmpty()
                            || !issue.stopped().values().containsAll(aliases.keySet())
                            || (issue.kind() == Kind.STOP || dispatch)
                                    && (!covered.containsAll(issue.stopped().values())
                                            || item.owner().isEmpty())
                            || !item.leaseId().equals(item.issueId())
                                    && ids.contains(item.leaseId())
                            || item.topologyRevision() < issue.topologyRevision()
                            || (issue.kind() != Kind.REGION || item.owner().isEmpty())
                                    && item.topologyRevision() != issue.topologyRevision()
                            || issue.kind() != Kind.REGION
                                    && (item.owner().isEmpty()
                                            || !owned(
                                                            issue.owner().orElseThrow(),
                                                            item.owner().orElseThrow().ownerEpoch())
                                                    .equals(item.owner().orElseThrow()))
                            || item.owner()
                                    .filter(source -> !source.node().equals(issue.controller()))
                                    .isPresent())
                        throw invalid(InvalidCheckpointException.Reason.STATE);
                    live.add(item);
                }
                if (live.isEmpty()) throw invalid(InvalidCheckpointException.Reason.STATE);
            }
            if (issues.stream().filter(issue -> !issue.closed()).count() != live.size())
                throw invalid(InvalidCheckpointException.Reason.STATE);
            boolean revoked =
                    live.stream()
                            .anyMatch(
                                    item ->
                                            !item.pendingDispatches().isEmpty()
                                                    || item.stopProofs().stream()
                                                            .anyMatch(
                                                                    proof ->
                                                                            RevokedDispatchCheckpoint
                                                                                    .recovered(
                                                                                            proof
                                                                                                    .confirmation())));
            if (version < 8 && (version == 7) != revoked
                    || version < 7
                            && (version == 6)
                                    != issues.stream()
                                            .anyMatch(
                                                    issue ->
                                                            !issue.closed()
                                                                    && issue.kind()
                                                                            == Kind.DISPATCH))
                throw invalid(InvalidCheckpointException.Reason.DATA);
            if (version < 9
                            && (version == 8)
                                    != live.stream().anyMatch(HoldCheckpoint::executionRecovery)
                    || version == 9 && !ordinaryRevocation(issues, live))
                throw invalid(InvalidCheckpointException.Reason.DATA);
            return new Image(issues, live);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | java.time.DateTimeException
                | NullPointerException
                | ClassCastException failure) {
            throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    private record Event(Issue issue, boolean opening) {}

    private static void validateLifecycle(List<Issue> issues) {
        var events = new TreeMap<Long, Event>();
        var byId = new HashMap<UUID, Issue>();
        long previous = 0;
        for (var issue : issues) {
            if (issue.openedAt() <= previous
                    || events.put(issue.openedAt(), new Event(issue, true)) != null
                    || issue.closed()
                            && events.put(issue.closedAt(), new Event(issue, false)) != null)
                throw invalid(InvalidCheckpointException.Reason.STATE);
            byId.put(issue.leaseId(), issue);
            previous = issue.openedAt();
        }
        if (events.firstKey() != 1
                || events.lastKey()
                        != issues.size() + issues.stream().filter(Issue::closed).count())
            throw invalid(InvalidCheckpointException.Reason.STATE);
        var active = new HashSet<UUID>();
        for (var event : events.values()) {
            var issue = event.issue();
            if (!event.opening()) {
                if (!active.remove(issue.leaseId()))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                continue;
            }
            if (!active.containsAll(issue.replaced())
                    || issue.admittedActive()
                            != active.size()
                                    + 1L
                                    + issue.batchEnd()
                                    - issue.ordinal()
                                    - issue.replaced().size())
                throw invalid(InvalidCheckpointException.Reason.STATE);
            for (var id : issue.replaced()) {
                var prior = byId.get(id);
                var stopped = issue.stopped().get(prior.controller().nodeId());
                if (stopped == null
                        || !(prior.owner().isPresent()
                                ? owned(prior.owner().orElseThrow(), stopped.ownerEpoch())
                                        .equals(stopped)
                                : prior.controller().equals(stopped.node())))
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
            active.add(issue.leaseId());
        }
    }

    private HoldCheckpoint() {}
}
