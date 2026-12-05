package merak.internal;

import merak.api.*;
import merak.graph.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 按原attempt保留效果事实；归档中不包含SDK、任务、工厂或owner回调。 */
final class AttemptEffectCheckpoint {
    record Entry(
            AttemptIdentity attempt,
            String dispatchState,
            boolean permitted,
            Values local,
            List<StopRecoveryCheckpoint.Binding> bindings,
            long resolvedEpoch,
            Optional<Values> recoveryView) {
        Entry(
                AttemptIdentity attempt,
                String dispatchState,
                boolean permitted,
                Values local,
                List<StopRecoveryCheckpoint.Binding> bindings,
                long resolvedEpoch) {
            this(
                    attempt,
                    dispatchState,
                    permitted,
                    local,
                    bindings,
                    resolvedEpoch,
                    Optional.empty());
        }

        Entry {
            Objects.requireNonNull(attempt);
            DispatchGate.State.valueOf(dispatchState);
            local = JsonConfiguration.freeze(local);
            bindings = List.copyOf(bindings);
            recoveryView = recoveryView.map(JsonConfiguration::freeze);
            fields(
                    local,
                    "ended",
                    "actorStopped",
                    "workers",
                    "unprovenWrites",
                    "completedWrite",
                    "operations");
            count(local, "workers");
            count(local, "unprovenWrites");
            flag(local, "ended");
            flag(local, "actorStopped");
            flag(local, "completedWrite");
            for (var raw : list(local, "operations")) {
                var row = object(raw);
                fields(row, "pipelineIndex", "write", "completed", "cancellationAcknowledged");
                count(row, "pipelineIndex");
                flag(row, "write");
                if (flag(row, "cancellationAcknowledged") && !flag(row, "completed"))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            }
            boolean execution =
                    permitted
                            && StopRecoveryCheckpoint.executionRecoverable(bindings)
                            && !dispatchState.equals("ISSUED")
                            && !dispatchState.equals("REVOKED");
            if (bindings.stream().anyMatch(StopRecoveryCheckpoint.Binding::executionFence)
                    && !StopRecoveryCheckpoint.executionRecoverable(bindings))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (resolvedEpoch < 0
                    || resolvedEpoch != 0
                            && (resolvedEpoch <= attempt.ownerEpoch()
                                    || !dispatchState.equals("REVOKED")
                                            && !localExited(local)
                                            && !execution
                                    || AttemptEffectCheckpoint.writeObserved(local)))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (resolvedEpoch != 0 && execution && !localExited(local))
                new StopRecoveryCheckpoint.Target(attempt, dispatchState, local, bindings, true);
            if (resolvedEpoch != 0 && dispatchState.equals("ISSUED"))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (resolvedEpoch != 0 && dispatchState.equals("REVOKED"))
                new RevokedDispatchCheckpoint.Target(attempt, local);
            if ((dispatchState.equals("ISSUED") || dispatchState.equals("REVOKED"))
                    && (number(local, "workers") != 0
                            || number(local, "unprovenWrites") != 0
                            || flag(local, "completedWrite")
                            || !list(local, "operations").isEmpty()))
                throw invalid(InvalidCheckpointException.Reason.STATE);
        }

        boolean executionRecoverable() {
            return permitted
                    && StopRecoveryCheckpoint.executionRecoverable(bindings)
                    && !dispatchState.equals("ISSUED")
                    && !dispatchState.equals("REVOKED");
        }

        boolean writeObserved() {
            return AttemptEffectCheckpoint.writeObserved(local)
                    || number(local, "unprovenWrites") != 0 && !executionRecoverable();
        }

        boolean confirmed() {
            return (resolvedEpoch != 0
                                    && (dispatchState.equals("REVOKED") || executionRecoverable())
                            || localExited(local))
                    && !writeObserved()
                    && (resolvedEpoch != 0
                            || list(local, "operations").stream()
                                    .map(CheckpointValues::object)
                                    .allMatch(
                                            row ->
                                                    flag(row, "completed")
                                                            && (!flag(row, "write")
                                                                    || flag(
                                                                            row,
                                                                            "cancellationAcknowledged"))));
        }

        boolean settled(boolean successful) {
            return resolvedEpoch != 0
                    || flag(local, "ended")
                            && (number(local, "workers") == 0 || successful)
                            && (number(local, "unprovenWrites") == 0 || successful)
                            && list(local, "operations").stream()
                                    .map(CheckpointValues::object)
                                    .allMatch(row -> flag(row, "completed"));
        }

        Entry resolved(long epoch) {
            return new Entry(
                    attempt, dispatchState, permitted, local, bindings, epoch, recoveryView);
        }

        boolean needsView() {
            return permitted
                    && resolvedEpoch == 0
                    && !writeObserved()
                    && !bindings.isEmpty()
                    && (localExited(local) && !pendingIndexes().isEmpty()
                            || executionRecoverable()
                                    && !localExited(local)
                                    && !list(local, "operations").isEmpty());
        }

        Entry withView(Values view) {
            return new Entry(
                    attempt,
                    dispatchState,
                    permitted,
                    local,
                    bindings,
                    resolvedEpoch,
                    Optional.of(view));
        }

        private Set<Integer> pendingIndexes() {
            var needed = new HashSet<Integer>();
            for (var raw : list(local, "operations")) {
                var row = object(raw);
                if (!flag(row, "completed")
                        || flag(row, "write") && !flag(row, "cancellationAcknowledged"))
                    needed.add(count(row, "pipelineIndex"));
            }
            return needed;
        }

        Optional<StopRecoveryCheckpoint.Target> pendingTarget() {
            if (!permitted
                    || writeObserved()
                    || dispatchState.equals("ISSUED")
                    || dispatchState.equals("REVOKED")) return Optional.empty();
            if (!localExited(local))
                return executionRecoverable()
                        ? Optional.of(
                                new StopRecoveryCheckpoint.Target(
                                        attempt, dispatchState, local, bindings, true))
                        : Optional.empty();
            var needed = pendingIndexes();
            var available =
                    bindings.stream()
                            .filter(binding -> needed.contains(binding.pipelineIndex()))
                            .toList();
            if (needed.isEmpty() || available.size() != needed.size()) return Optional.empty();
            return Optional.of(
                    new StopRecoveryCheckpoint.Target(attempt, dispatchState, local, available));
        }

        HoldCheckpoint.StopProof stopProof() {
            if (!confirmed()) throw invalid(InvalidCheckpointException.Reason.STATE);
            if (resolvedEpoch != 0) {
                if (dispatchState.equals("REVOKED"))
                    return RevokedDispatchCheckpoint.resolved(
                            new RevokedDispatchCheckpoint.Target(attempt, local), resolvedEpoch);
                return StopRecoveryCheckpoint.resolved(
                        pendingTarget()
                                .orElseThrow(
                                        () -> invalid(InvalidCheckpointException.Reason.STATE)),
                        resolvedEpoch);
            }
            var data = new LinkedHashMap<>(local.asMap());
            var operations = new ArrayList<Object>();
            for (var raw : list(local, "operations")) {
                var row = new LinkedHashMap<>(object(raw).asMap());
                row.remove("pipelineIndex");
                operations.add(row);
            }
            data.put("operations", operations);
            return new HoldCheckpoint.StopProof(attempt, dispatchState, Values.copyOf(data));
        }
    }

    record Image(Map<AttemptIdentity, Entry> entries, Map<NodeIdentity, Long> unknownThrough) {
        Image {
            entries = Collections.unmodifiableMap(new LinkedHashMap<>(entries));
            unknownThrough = Collections.unmodifiableMap(new LinkedHashMap<>(unknownThrough));
        }

        Values checkpoint() {
            var rows =
                    entries.values().stream()
                            .map(
                                    entry ->
                                            Map.of(
                                                    "attempt",
                                                    attempt(entry.attempt()),
                                                    "dispatchState",
                                                    entry.dispatchState(),
                                                    "permitted",
                                                    entry.permitted(),
                                                    "local",
                                                    entry.local().asMap(),
                                                    "bindings",
                                                    entry.bindings().stream()
                                                            .map(StopRecoveryCheckpoint::binding)
                                                            .toList(),
                                                    "resolvedEpoch",
                                                    entry.resolvedEpoch(),
                                                    "recoveryView",
                                                    entry.recoveryView().map(Values::asMap).stream()
                                                            .toList()))
                            .toList();
            boolean revoked =
                    entries.values().stream()
                            .anyMatch(
                                    entry ->
                                            entry.dispatchState().equals("REVOKED")
                                                    && entry.resolvedEpoch() != 0);
            boolean execution =
                    entries.values().stream()
                            .flatMap(entry -> entry.bindings().stream())
                            .anyMatch(StopRecoveryCheckpoint.Binding::executionFence);
            return JsonConfiguration.freeze(
                    Values.copyOf(
                            Map.of(
                                    "formatVersion",
                                    execution ? 4 : revoked ? 3 : 2,
                                    "entries",
                                    rows,
                                    "unknownThrough",
                                    unknownThrough.entrySet().stream()
                                            .map(
                                                    entry ->
                                                            Map.of(
                                                                    "node",
                                                                    node(entry.getKey()),
                                                                    "attempts",
                                                                    entry.getValue()))
                                            .toList())));
        }
    }

    private AttemptEffectCheckpoint() {}

    static int recoveryRecords(Set<AttemptIdentity> attempts) {
        var logical = new HashSet<AttemptIdentity>();
        attempts.forEach(attempt -> logical.add(owned(attempt, 0)));
        return attempts.size() - logical.size();
    }

    private static boolean localExited(Values local) {
        return flag(local, "ended")
                && flag(local, "actorStopped")
                && number(local, "workers") == 0
                && number(local, "unprovenWrites") == 0;
    }

    private static boolean writeObserved(Values local) {
        return flag(local, "completedWrite")
                || list(local, "operations").stream()
                        .map(CheckpointValues::object)
                        .anyMatch(
                                row ->
                                        flag(row, "write")
                                                && flag(row, "completed")
                                                && !flag(row, "cancellationAcknowledged"));
    }

    static Entry capture(
            DispatchGate.Lease lease,
            boolean permitted,
            List<StopRecoveryCheckpoint.Binding> bindings) {
        var snapshot = lease.effectsCheckpoint();
        return new Entry(
                lease.attempt(), snapshot.state().name(), permitted, snapshot.local(), bindings, 0);
    }

    static Image decode(Values raw, int maximum) {
        fields(raw, "formatVersion", "entries", "unknownThrough");
        long version = number(raw, "formatVersion");
        if (version < 1 || version > 4) throw invalid(InvalidCheckpointException.Reason.DATA);
        if (list(raw, "entries").size() > maximum || list(raw, "unknownThrough").size() > maximum)
            throw invalid(InvalidCheckpointException.Reason.LIMIT);
        var entries = new LinkedHashMap<AttemptIdentity, Entry>();
        var unknown = new LinkedHashMap<NodeIdentity, Long>();
        for (var value : list(raw, "entries")) {
            var row = object(value);
            if (version == 1)
                fields(
                        row,
                        "attempt",
                        "dispatchState",
                        "permitted",
                        "local",
                        "bindings",
                        "resolvedEpoch");
            else
                fields(
                        row,
                        "attempt",
                        "dispatchState",
                        "permitted",
                        "local",
                        "bindings",
                        "resolvedEpoch",
                        "recoveryView");
            var views = version == 1 ? List.of() : list(row, "recoveryView");
            if (views.size() > 1) throw invalid(InvalidCheckpointException.Reason.STATE);
            var bindings = new ArrayList<StopRecoveryCheckpoint.Binding>();
            for (var item : list(row, "bindings")) {
                bindings.add(StopRecoveryCheckpoint.binding(item, version >= 4));
            }
            var entry =
                    new Entry(
                            attempt(get(row, "attempt")),
                            text(row, "dispatchState"),
                            flag(row, "permitted"),
                            object(get(row, "local")),
                            bindings,
                            number(row, "resolvedEpoch"),
                            views.isEmpty() ? Optional.empty() : Optional.of(object(views.get(0))));
            if (version >= 2 && entry.needsView() && entry.recoveryView().isEmpty())
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (entries.put(entry.attempt(), entry) != null)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        boolean execution =
                entries.values().stream()
                        .flatMap(entry -> entry.bindings().stream())
                        .anyMatch(StopRecoveryCheckpoint.Binding::executionFence);
        if ((version == 4) != execution
                || version < 4
                        && (version == 3)
                                != entries.values().stream()
                                        .anyMatch(
                                                entry ->
                                                        entry.dispatchState().equals("REVOKED")
                                                                && entry.resolvedEpoch() != 0))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        for (var value : list(raw, "unknownThrough")) {
            var row = object(value);
            fields(row, "node", "attempts");
            long attempts = number(row, "attempts");
            if (attempts < 1 || unknown.put(node(get(row, "node")), attempts) != null)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        return new Image(entries, unknown);
    }

    static Image legacy(ScopeHistoryCheckpoint.Image scopes) {
        var unknown = new LinkedHashMap<NodeIdentity, Long>();
        for (var node : nodes(scopes).values())
            if (node.attemptsStarted() > 0) unknown.put(node.identity(), node.attemptsStarted());
        return new Image(Map.of(), unknown);
    }

    private static Map<NodeIdentity, NodeSnapshot> nodes(ScopeHistoryCheckpoint.Image scopes) {
        var nodes = new LinkedHashMap<NodeIdentity, NodeSnapshot>();
        for (var scope : scopes.scopes().values()) {
            scope.nodes().values().forEach(node -> nodes.put(node.identity(), node));
            scope.topology()
                    .retired()
                    .values()
                    .forEach(instance -> nodes.put(instance.node().identity(), instance.node()));
        }
        return nodes;
    }

    static void validate(
            Image image,
            ScopeHistoryCheckpoint.Image scopes,
            ScopeDefinitions.Image definitions,
            long savedEpoch,
            long savedRevision,
            int maximum) {
        if (image.entries().size() - recoveryRecords(image.entries().keySet()) > maximum)
            throw invalid(InvalidCheckpointException.Reason.LIMIT);
        var nodes = nodes(scopes);
        var coverage = new HashMap<NodeIdentity, Set<Long>>();
        var logical = new HashMap<NodeIdentity, Map<Long, AttemptIdentity>>();
        image.unknownThrough()
                .forEach(
                        (node, attempts) -> {
                            if (!nodes.containsKey(node)
                                    || attempts < 1
                                    || attempts > nodes.get(node).attemptsStarted())
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                        });
        for (var entry : image.entries().values()) {
            var source = entry.attempt();
            var scope = scopes.scopes().get(source.node().path());
            if (!source.node().runId().equals(scopes.runId())
                    || scope == null
                    || source.ownerEpoch() > savedEpoch
                    || source.createdRevision() > savedRevision
                    || entry.resolvedEpoch() > savedEpoch)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            ScopeHistoryCheckpoint.validateSource(scope, source);
            var previous =
                    logical.computeIfAbsent(source.node(), ignored -> new HashMap<>())
                            .putIfAbsent(source.number(), source);
            if (previous != null && !owned(previous, source.ownerEpoch()).equals(source))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            coverage.computeIfAbsent(source.node(), ignored -> new HashSet<>())
                    .add(source.number());
            var node = OwnerCheckpoint.stopTargetDefinition(definitions, source);
            if (entry.permitted() != HoldCheckpoint.stoppable(node)
                    || !entry.bindings().equals(StopRecoveryCheckpoint.bindings(node)))
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
            if (entry.resolvedEpoch() != 0) entry.stopProof();
            boolean anyWrite =
                    node.pipeline().stream()
                            .filter(factory -> factory instanceof TaskBinding)
                            .map(factory -> (TaskBinding) factory)
                            .anyMatch(
                                    binding ->
                                            binding.descriptor()
                                                    .filter(
                                                            descriptor ->
                                                                    descriptor.effect()
                                                                            == TaskDescriptor.Effect
                                                                                    .WRITE)
                                                    .isPresent());
            if ((flag(entry.local(), "completedWrite")
                            || number(entry.local(), "unprovenWrites") != 0)
                    && !anyWrite) throw invalid(InvalidCheckpointException.Reason.STATE);
            for (var raw : list(entry.local(), "operations")) {
                var operation = object(raw);
                int index = count(operation, "pipelineIndex");
                if (index >= node.pipeline().size())
                    throw invalid(InvalidCheckpointException.Reason.GRAPH);
                if (node.pipeline().get(index) instanceof TaskBinding binding
                        && binding.descriptor().isPresent()
                        && flag(operation, "write")
                                != (binding.descriptor().orElseThrow().effect()
                                        == TaskDescriptor.Effect.WRITE))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            }
        }
        for (var node : nodes.values()) {
            long floor = image.unknownThrough().getOrDefault(node.identity(), 0L);
            var known = coverage.getOrDefault(node.identity(), Set.of());
            if (node.attemptsStarted() > maximum)
                throw invalid(InvalidCheckpointException.Reason.LIMIT);
            for (long number = floor + 1; number <= node.attemptsStarted(); number++)
                if (!known.contains(number)) throw invalid(InvalidCheckpointException.Reason.STATE);
        }
    }

    static boolean related(
            Entry entry,
            AttemptIdentity target,
            Map<String, ScopeHistoryCheckpoint.Origin> scopes) {
        var current = entry.attempt();
        var scope = scopes.get(current.node().path());
        while (true) {
            if (current.node().equals(target.node()) && current.number() <= target.number())
                return true;
            if (scope == null || scope.parent().isEmpty()) return false;
            current = scope.parent().orElseThrow();
            scope = scopes.get(current.node().path());
        }
    }

    static void validateHolds(Image image, EvolutionHolds holds) {
        for (var aliases : holds.stopAliases().values())
            for (var original : aliases.values())
                if (!image.entries().containsKey(original))
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        for (var proofs : holds.stopProofs().values())
            for (var proof : proofs) {
                var entry = image.entries().get(proof.attempt());
                if (RevokedDispatchCheckpoint.recovered(proof.confirmation())) {
                    RevokedDispatchCheckpoint.validateEffect(
                            RevokedDispatchCheckpoint.validateResolved(
                                    proof.confirmation(), proof.attempt(), proof.dispatchState()),
                            entry);
                    if (entry.resolvedEpoch() < number(proof.confirmation(), "ownerEpoch"))
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                }
                if (entry == null) {
                    if (image.unknownThrough().getOrDefault(proof.attempt().node(), 0L)
                            < proof.attempt().number())
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                } else if (!entry.confirmed())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            }
        for (var targets : holds.pendingStops().values())
            for (var target : targets) {
                var entry = image.entries().get(target.attempt());
                if (entry == null) {
                    if (image.unknownThrough().getOrDefault(target.attempt().node(), 0L)
                            < target.attempt().number())
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                } else if (entry.writeObserved())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            }
        for (var targets : holds.pendingDispatches().values())
            for (var target : targets)
                RevokedDispatchCheckpoint.validateEffect(
                        target, image.entries().get(target.attempt()));
    }
}
