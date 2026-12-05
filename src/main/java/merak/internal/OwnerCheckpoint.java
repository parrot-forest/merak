package merak.internal;

import merak.api.*;
import java.util.*;
import java.util.function.Supplier;

/** 原owner在一条消息边界捕获不可变数据；编码由独立执行面调用。 */
final class OwnerCheckpoint {
    record Scope(Map<String, Object> link, Supplier<Values> coordinator) {
        Scope {
            link = Map.copyOf(link);
        }
    }

    record Control(Map<String, Object> metadata, Supplier<Values> state) {
        Control {
            metadata = Map.copyOf(metadata);
        }
    }

    record Capture(
            Values body,
            List<Scope> scopes,
            List<Control> controls,
            Optional<Supplier<Values>> scopeHistory,
            Optional<Supplier<Values>> evolution) {
        Capture(Values body, List<Scope> scopes, List<Control> controls) {
            this(body, scopes, controls, Optional.empty(), Optional.empty());
        }

        Capture(
                Values body,
                List<Scope> scopes,
                List<Control> controls,
                Optional<Supplier<Values>> history) {
            this(body, scopes, controls, history, Optional.empty());
        }

        Capture {
            scopes = List.copyOf(scopes);
            controls = List.copyOf(controls);
        }

        Values encode() {
            try {
                var document = new LinkedHashMap<>(body.asMap());
                var rows = new ArrayList<Object>();
                for (var scope : scopes) {
                    var row = new LinkedHashMap<>(scope.link());
                    row.put("coordinator", scope.coordinator().get().asMap());
                    rows.add(row);
                }
                document.put("scopes", rows);
                var controlRows = new ArrayList<Object>();
                for (var control : controls) {
                    var row = new LinkedHashMap<>(control.metadata());
                    row.put("state", control.state().get().asMap());
                    controlRows.add(row);
                }
                document.put("controls", controlRows);
                scopeHistory.ifPresent(
                        history -> document.put("scopeHistory", history.get().asMap()));
                evolution.ifPresent(image -> document.put("evolution", image.get().asMap()));
                return JsonConfiguration.freeze(Values.copyOf(document));
            } catch (InvalidCheckpointException failure) {
                throw failure;
            } catch (IllegalArgumentException | NullPointerException failure) {
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            }
        }
    }

    private OwnerCheckpoint() {}

    static Map<String, Object> activation(ExecutionCoordinator.Activation activation) {
        var inputs = new LinkedHashMap<String, Object>();
        activation
                .inputs()
                .forEach((key, value) -> inputs.put(key, ExpansionValues.document(value)));
        var results = new LinkedHashMap<String, Object>();
        activation
                .inputResults()
                .forEach((key, value) -> results.put(key, ExpansionValues.document(value)));
        var outcomes = new LinkedHashMap<String, Object>();
        activation
                .inputOutcomes()
                .forEach((key, value) -> outcomes.put(key, CheckpointValues.outcome(value)));
        return Map.of(
                "attempt",
                CheckpointValues.attempt(activation.attempt()),
                "inputs",
                inputs,
                "results",
                results,
                "inherited",
                ExpansionValues.document(activation.inherited()),
                "outcomes",
                outcomes,
                "winner",
                activation.joinWinner().stream().toList());
    }

    static ExecutionCoordinator.Activation activation(
            merak.graph.ActorAgentGraph graph, Object raw, long epoch) {
        var data = CheckpointValues.object(raw);
        CheckpointValues.fields(
                data, "attempt", "inputs", "results", "inherited", "outcomes", "winner");
        var previous = CheckpointValues.attempt(CheckpointValues.get(data, "attempt"));
        if (previous.ownerEpoch() >= epoch)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
        var node = graph.nodes().get(previous.node().nodeId());
        if (node == null) throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        var inputs = values(CheckpointValues.get(data, "inputs"));
        var results = values(CheckpointValues.get(data, "results"));
        var outcomes = new LinkedHashMap<String, InputOutcome>();
        CheckpointValues.object(CheckpointValues.get(data, "outcomes"))
                .asMap()
                .forEach((key, value) -> outcomes.put(key, CheckpointValues.outcome(value)));
        var winners = CheckpointValues.list(data, "winner");
        if (winners.size() > 1
                || !outcomes.keySet().equals(node.dependencies())
                || !inputs.keySet().equals(results.keySet()))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        Optional<String> winner =
                winners.isEmpty() ? Optional.empty() : Optional.of((String) winners.get(0));
        if (winner.isPresent()
                && (node.controls().join() != merak.graph.JoinPolicy.ANY_SUCCESS
                        || !outcomes.containsKey(winner.get())
                        || outcomes.get(winner.get()).state() != NodeState.SUCCEEDED))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        for (var entry : outcomes.entrySet()) {
            String key = entry.getKey();
            var outcome = entry.getValue();
            boolean included =
                    outcome.state() == NodeState.SUCCEEDED
                            && (winner.isEmpty() || winner.get().equals(key));
            if (inputs.containsKey(key) != included
                    || included
                            && (!outcome.output().equals(inputs.get(key))
                                    || !outcome.result().equals(results.get(key))))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        }
        if (!outcomes.keySet().containsAll(inputs.keySet()))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        return new ExecutionCoordinator.Activation(
                node,
                CheckpointValues.owned(previous, epoch),
                inputs,
                ExpansionValues.fromDocument(CheckpointValues.get(data, "inherited")),
                results,
                outcomes,
                winner);
    }

    private static Map<String, Values> values(Object raw) {
        var result = new LinkedHashMap<String, Values>();
        CheckpointValues.object(raw)
                .asMap()
                .forEach((key, value) -> result.put(key, ExpansionValues.fromDocument(value)));
        return result;
    }

    private record LoopKey(NodeIdentity node, String definition) {}

    private record LoopTotals(long iterations, long nodes) {}

    static void validateHolds(
            ScopeHistoryCheckpoint.Image archive,
            ScopeDefinitions.Image definitions,
            EvolutionOperations operations,
            Values resources,
            EvolutionHolds holds,
            long savedEpoch,
            long savedRevision) {
        var budget =
                EvolutionBudget.restore(
                        CheckpointValues.object(CheckpointValues.get(resources, "evolution")));
        if (budget.holdIssues() != holds.issuedCount())
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        var validations = budget.validationSources();
        var usedValidations = new HashSet<Long>();
        var usedOperations = new HashSet<EvolutionOperations.Key>();
        for (var issue : holds.issuanceHistory()) {
            var controller = issue.controller();
            var scope = archive.scopes().get(controller.path());
            var definition =
                    definitions
                            .history()
                            .get(
                                    new ScopeDefinitions.Revision(
                                            controller.path(), issue.topologyRevision()));
            if (!controller.runId().equals(archive.runId())
                    || scope == null
                    || scope.origin().iteration() != controller.iteration()
                    || definition == null
                    || !Objects.equals(
                            definition.generations().get(controller.nodeId()),
                            controller.generation()))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            var node = definition.graph().nodes().get(controller.nodeId());
            var policy =
                    node.evolutionPolicy()
                            .orElseThrow(
                                    () ->
                                            CheckpointValues.invalid(
                                                    InvalidCheckpointException.Reason.GRAPH));
            var limits = policy.holdLimits();
            if (!policy.modes().contains(GraphEvolutionMode.PATCH_SCOPE)
                    || issue.batchEnd() > limits.maxTotalPerRun()
                    || issue.admittedActive() > limits.maxActivePerRun()
                    || issue.members().size() > limits.maxNodesPerHold()
                    || issue.ttlNanos() > limits.maxTtl().toNanos()
                    || issue.kind() == HoldCheckpoint.Kind.STOP && !policy.allowsStopping())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            issue.owner()
                    .ifPresent(
                            source -> {
                                if (source.ownerEpoch() > savedEpoch
                                        || source.createdRevision() > savedRevision)
                                    throw CheckpointValues.invalid(
                                            InvalidCheckpointException.Reason.IDENTITY);
                                ScopeHistoryCheckpoint.validateSource(scope, source);
                            });
            for (var member : issue.members().values()) {
                var active = scope.topology().active().get(member.node().nodeId());
                var actual =
                        active != null && active.instanceId().equals(member.instanceId())
                                ? new ScopeTopologySnapshot.Instance(
                                        active.instanceId(),
                                        active.declarationIndex(),
                                        scope.nodes().get(member.node().nodeId()))
                                : scope.topology().retired().get(member.instanceId());
                if (actual == null
                        || !actual.node().identity().equals(member.node())
                        || actual.declarationIndex() != member.declarationIndex()
                        || !Objects.equals(
                                definition.generations().get(member.node().nodeId()),
                                member.node().generation()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
            for (var stopped : issue.stopped().values()) {
                if (stopped.ownerEpoch() > savedEpoch || stopped.createdRevision() > savedRevision)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                ScopeHistoryCheckpoint.validateSource(scope, stopped);
            }
            for (var proof : holds.stopProofs().getOrDefault(issue.leaseId(), List.of())) {
                var target =
                        validateStopTarget(
                                archive,
                                definitions,
                                issue,
                                proof.attempt(),
                                savedEpoch,
                                savedRevision);
                if (issue.kind() == HoldCheckpoint.Kind.DISPATCH
                        && (!proof.dispatchState().equals("REVOKED")
                                || !issue.stopped().containsValue(proof.attempt())))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                if (!proof.dispatchState().equals("ISSUED")
                        && !proof.dispatchState().equals("REVOKED")
                        && !HoldCheckpoint.stoppable(target))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
                if (RevokedDispatchCheckpoint.recovered(proof.confirmation())) {
                    if (CheckpointValues.number(proof.confirmation(), "ownerEpoch") > savedEpoch)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                    RevokedDispatchCheckpoint.validateResolved(
                            proof.confirmation(), proof.attempt(), proof.dispatchState());
                } else if (StopRecoveryCheckpoint.recovered(proof.confirmation())) {
                    if (CheckpointValues.number(proof.confirmation(), "ownerEpoch") > savedEpoch)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                    StopRecoveryCheckpoint.validateBindings(
                            target,
                            StopRecoveryCheckpoint.validateResolved(
                                    proof.confirmation(), proof.attempt(), proof.dispatchState()));
                }
            }
            for (var pending : holds.pendingStops().getOrDefault(issue.leaseId(), List.of())) {
                var target =
                        validateStopTarget(
                                archive,
                                definitions,
                                issue,
                                pending.attempt(),
                                savedEpoch,
                                savedRevision);
                StopRecoveryCheckpoint.validateBindings(target, pending);
            }
            for (var pending : holds.pendingDispatches().getOrDefault(issue.leaseId(), List.of())) {
                if (issue.kind() != HoldCheckpoint.Kind.STOP
                                && issue.kind() != HoldCheckpoint.Kind.DISPATCH
                        || issue.kind() == HoldCheckpoint.Kind.DISPATCH
                                && !issue.stopped().containsValue(pending.attempt()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                validateStopTarget(
                        archive, definitions, issue, pending.attempt(), savedEpoch, savedRevision);
            }
            if (issue.kind() == HoldCheckpoint.Kind.REGION) {
                var region =
                        definition.graph().evolutionRegions().get(issue.region().orElseThrow());
                var batch =
                        holds.issuanceHistory().stream()
                                .filter(other -> other.batchEnd() == issue.batchEnd())
                                .toList();
                if (region == null
                        || !region.controller().equals(controller.nodeId())
                        || !region.members().equals(issue.members().keySet())
                        || region.ttl().toNanos() != issue.ttlNanos()
                        || batch.size() != definition.graph().evolutionRegions().size()
                        || batch.stream()
                                .anyMatch(
                                        other ->
                                                other.kind() != HoldCheckpoint.Kind.REGION
                                                        || !other.controller()
                                                                .path()
                                                                .equals(controller.path())
                                                        || other.controller().iteration()
                                                                != controller.iteration()
                                                        || other.topologyRevision()
                                                                != issue.topologyRevision()
                                                        || other.admittedActive()
                                                                != issue.admittedActive())
                        || batch.stream()
                                        .map(other -> other.region().orElseThrow())
                                        .distinct()
                                        .count()
                                != batch.size())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            } else if (issue.kind() == HoldCheckpoint.Kind.DISPATCH) {
                var source = issue.owner().orElseThrow();
                var operation =
                        operations.entries().stream()
                                .filter(
                                        entry ->
                                                entry.mode() == GraphEvolutionMode.PATCH_SCOPE
                                                        && entry.request()
                                                                        .expectedTopologyRevision()
                                                                == issue.topologyRevision()
                                                        && CheckpointValues.owned(
                                                                        source,
                                                                        entry.source().ownerEpoch())
                                                                .equals(entry.source()))
                                .findFirst()
                                .orElseThrow(
                                        () ->
                                                CheckpointValues.invalid(
                                                        InvalidCheckpointException.Reason
                                                                .IDENTITY));
                if (!usedOperations.add(operation.key()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            } else {
                var kind =
                        issue.kind() == HoldCheckpoint.Kind.STOP
                                ? EvolutionBudget.ValidationKind.STOP
                                : EvolutionBudget.ValidationKind.PREPARE;
                var validation =
                        validations.stream()
                                .filter(
                                        value ->
                                                value.kind() == kind
                                                        && value.source()
                                                                .equals(issue.owner().orElseThrow())
                                                        && value.topologyRevision()
                                                                == issue.topologyRevision()
                                                        && !usedValidations.contains(
                                                                value.ordinal()))
                                .findFirst()
                                .orElseThrow(
                                        () ->
                                                CheckpointValues.invalid(
                                                        InvalidCheckpointException.Reason.STATE));
                usedValidations.add(validation.ordinal());
            }
        }
    }

    private static merak.graph.ActorAgentGraph.Node validateStopTarget(
            ScopeHistoryCheckpoint.Image archive,
            ScopeDefinitions.Image definitions,
            HoldCheckpoint.Issue issue,
            AttemptIdentity attempt,
            long savedEpoch,
            long savedRevision) {
        var scope = archive.scopes().get(attempt.node().path());
        if (issue.closed()
                || issue.kind() != HoldCheckpoint.Kind.STOP
                        && issue.kind() != HoldCheckpoint.Kind.DISPATCH
                || scope == null
                || attempt.ownerEpoch() > savedEpoch
                || attempt.createdRevision() > savedRevision)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
        ScopeHistoryCheckpoint.validateSource(scope, attempt);
        var ancestor = attempt;
        var ancestry = scope;
        boolean related = false;
        while (true) {
            var current = ancestor;
            if (issue.stopped().values().stream()
                    .anyMatch(
                            stopped ->
                                    stopped.node().equals(current.node())
                                            && current.number() <= stopped.number())) {
                related = true;
                break;
            }
            if (ancestry.origin().parent().isEmpty()) break;
            ancestor = ancestry.origin().parent().orElseThrow();
            ancestry = archive.scopes().get(ancestor.node().path());
            if (ancestry == null)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        if (!related) throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
        return stopTargetDefinition(definitions, attempt);
    }

    static merak.graph.ActorAgentGraph.Node stopTargetDefinition(
            ScopeDefinitions.Image definitions, AttemptIdentity attempt) {
        return definitions.history().entrySet().stream()
                .filter(
                        entry ->
                                entry.getKey().path().equals(attempt.node().path())
                                        && Objects.equals(
                                                entry.getValue()
                                                        .generations()
                                                        .get(attempt.node().nodeId()),
                                                attempt.node().generation()))
                .map(entry -> entry.getValue().graph().nodes().get(attempt.node().nodeId()))
                .filter(Objects::nonNull)
                .findFirst()
                .orElseThrow(
                        () -> CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH));
    }

    static void validateEvolution(
            ScopeHistoryCheckpoint.Image archive,
            ScopeDefinitions.Image definitions,
            EvolutionOperations operations,
            Values resources,
            long savedEpoch,
            long savedRevision) {
        var data = CheckpointValues.object(CheckpointValues.get(resources, "evolution"));
        var budget = EvolutionBudget.restore(data);
        for (var validation : budget.validationSources()) {
            var source = validation.source();
            var scope = archive.scopes().get(source.node().path());
            if (scope == null
                    || !source.node().runId().equals(archive.runId())
                    || source.ownerEpoch() > savedEpoch
                    || source.createdRevision() > savedRevision)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            ScopeHistoryCheckpoint.validateSource(scope, source);
            var policy =
                    definitions
                            .source(source, validation.topologyRevision())
                            .nodes()
                            .get(source.node().nodeId())
                            .evolutionPolicy()
                            .orElseThrow(
                                    () ->
                                            CheckpointValues.invalid(
                                                    InvalidCheckpointException.Reason.GRAPH));
            if (!policy.contractHash().equals(validation.policyHash())
                    || !policy.modes().contains(GraphEvolutionMode.PATCH_SCOPE)
                    || validation.kind() == EvolutionBudget.ValidationKind.STOP
                            && !policy.allowsStopping()
                    || validation.ordinal() > policy.limits().maxValidationAttempts())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        }
        long bytes = 0, nodes = 0, edges = 0, segments = 0, rewrites = 0, generation = 0;
        int depth = 0, templateDepth = 0;
        for (var operation : operations.entries()) {
            var scope = archive.scopes().get(operation.source().node().path());
            if (scope == null)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            ScopeHistoryCheckpoint.validateSource(scope, operation.source());
            bytes = Math.addExact(bytes, operation.request().documentBytes());
            boolean policyFound =
                    definitions.history().entrySet().stream()
                            .anyMatch(
                                    entry ->
                                            entry.getKey()
                                                            .path()
                                                            .equals(
                                                                    operation
                                                                            .source()
                                                                            .node()
                                                                            .path())
                                                    && Objects.equals(
                                                            entry.getValue()
                                                                    .generations()
                                                                    .get(
                                                                            operation
                                                                                    .source()
                                                                                    .node()
                                                                                    .nodeId()),
                                                            operation.source().node().generation())
                                                    && entry.getValue()
                                                            .graph()
                                                            .nodes()
                                                            .get(operation.source().node().nodeId())
                                                            .evolutionPolicy()
                                                            .filter(
                                                                    policy ->
                                                                            policy.contractHash()
                                                                                            .equals(
                                                                                                    operation
                                                                                                            .policyHash())
                                                                                    && policy.modes()
                                                                                            .contains(
                                                                                                    operation
                                                                                                            .mode()))
                                                            .isPresent());
            if (!policyFound)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            if (operation.admission().isEmpty()) continue;
            var admission = operation.admission().orElseThrow();
            var cost = admission.cost();
            nodes = Math.addExact(nodes, cost.nodes());
            edges = Math.addExact(edges, cost.edges());
            boolean segment = operation.mode() == GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                    patch = operation.mode() == GraphEvolutionMode.PATCH_SCOPE;
            if (segment) segments++;
            if (operation.mode() == GraphEvolutionMode.REWRITE_SELF) rewrites++;
            depth =
                    Math.max(
                            depth,
                            Math.addExact(
                                    scope.origin().depth() + (patch || segment ? 0 : 1),
                                    cost.templateDepth() - 1));
            templateDepth = Math.max(templateDepth, cost.templateDepth());
            if (patch) {
                var definition =
                        definitions
                                .history()
                                .get(
                                        new ScopeDefinitions.Revision(
                                                admission.scope(), admission.afterRevision()));
                if (definition == null)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
                generation =
                        Math.max(
                                generation,
                                definition.generations().values().stream()
                                        .mapToLong(Long::longValue)
                                        .max()
                                        .orElse(0));
            }
        }
        long resourceFormat = CheckpointValues.number(resources, "formatVersion");
        if (resourceFormat != 2 && resourceFormat != 3 && resourceFormat != 4
                || !budget.used()
                || !budget.accountedValidations()
                || CheckpointValues.number(data, "proposals") != operations.size()
                || CheckpointValues.number(data, "bytes") != bytes
                || CheckpointValues.number(data, "applied") != operations.admitted().size()
                || CheckpointValues.number(data, "nodes") != nodes
                || CheckpointValues.number(data, "edges") != edges
                || CheckpointValues.number(data, "segments") != segments
                || CheckpointValues.number(data, "rewrites") != rewrites
                || CheckpointValues.number(data, "scopeDepth") != depth
                || CheckpointValues.number(data, "templateDepth") != templateDepth
                || CheckpointValues.number(data, "generation") != generation)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
    }

    static void validateResources(
            ScopeHistoryCheckpoint.Image archive,
            ScopeDefinitions.Image definitions,
            IndexCheckpoint.Image history,
            Values resources) {
        long expected = archive.instanceNodes();
        if (archive.attempts() != CheckpointValues.number(resources, "attemptRecords"))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        var children = new HashMap<UUID, List<ScopeHistoryCheckpoint.Scope>>();
        for (var scope : archive.scopes().values()) {
            var origin = scope.origin();
            if (origin.kind() != ScopeHistoryCheckpoint.Kind.FAN_OUT
                    && origin.kind() != ScopeHistoryCheckpoint.Kind.LOOP) continue;
            var parent = origin.parent().orElseThrow();
            var control = archive.controls().get(parent.id());
            if (control == null
                    || control.kind() != origin.kind()
                    || !control.definition().equals(origin.definition())
                    || !CheckpointValues.owned(control.source(), parent.ownerEpoch()).equals(parent)
                    || control.parentRevision() != origin.parentRevision())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            children.computeIfAbsent(parent.id(), ignored -> new ArrayList<>()).add(scope);
        }
        for (var snapshot : history.fanOuts()) {
            var origin = archive.controls().get(snapshot.parent().id());
            var node =
                    definitions
                            .source(origin.source(), origin.parentRevision())
                            .nodes()
                            .get(origin.source().node().nodeId());
            var definition = node.fanOuts().get(snapshot.definition());
            if (definition == null)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            long reserved =
                    Math.multiplyExact(
                            (long) snapshot.expectedChildren(), definition.graph().nodes().size());
            if (!snapshot.sealed()
                    || snapshot.expectedChildren() > definition.limits().maxChildren()
                    || reserved > definition.limits().maxNodes()
                    || snapshot.activeChildren() > definition.limits().maxConcurrency()
                    || snapshot.phase() != FanOutSnapshot.Phase.RUNNING
                            && snapshot.activeChildren() != 0)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            var scopes = children.getOrDefault(snapshot.parent().id(), List.of());
            long materialized = 0;
            for (var scope : scopes) {
                if (scope.origin().ordinal() >= snapshot.expectedChildren())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                materialized =
                        Math.addExact(
                                materialized,
                                definitions.initial().get(scope.origin().path()).nodes().size());
            }
            if (materialized > reserved)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            expected = Math.addExact(expected, reserved - materialized);
        }
        var admitted = new LinkedHashMap<LoopKey, LoopTotals>();
        for (var raw : CheckpointValues.list(resources, "loops")) {
            var row = CheckpointValues.object(raw);
            var key =
                    new LoopKey(
                            CheckpointValues.node(CheckpointValues.get(row, "node")),
                            CheckpointValues.text(row, "definition"));
            var value =
                    new LoopTotals(
                            CheckpointValues.number(row, "iterations"),
                            CheckpointValues.number(row, "nodes"));
            if (value.iterations() < 1
                    || value.nodes() < value.iterations()
                    || admitted.put(key, value) != null)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        }
        var started = new HashMap<LoopKey, Long>();
        var materializedLoops = new HashMap<LoopKey, Long>();
        for (var snapshot : history.loops()) {
            var origin = archive.controls().get(snapshot.parent().id());
            var node =
                    definitions
                            .source(origin.source(), origin.parentRevision())
                            .nodes()
                            .get(origin.source().node().nodeId());
            var definition = node.loops().get(snapshot.definition());
            if (definition == null)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            var key = new LoopKey(snapshot.parent().node(), snapshot.definition());
            var total = admitted.getOrDefault(key, new LoopTotals(0, 0));
            if (snapshot.consumedIterations() > definition.limits().maxIterations()
                    || total.iterations() > definition.limits().maxIterations()
                    || snapshot.admittedNodes()
                            != Math.multiplyExact(
                                    (long) snapshot.consumedIterations(),
                                    definition.graph().nodes().size())
                    || snapshot.consumedIterations() > total.iterations()
                    || total.nodes()
                            != Math.multiplyExact(
                                    total.iterations(), definition.graph().nodes().size())
                    || total.nodes() > definition.limits().maxNodes())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            started.merge(key, (long) snapshot.startedIterations(), Math::addExact);
            for (var scope : children.getOrDefault(snapshot.parent().id(), List.of())) {
                if (scope.origin().iteration() > snapshot.startedIterations())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                materializedLoops.merge(
                        key,
                        (long) definitions.initial().get(scope.origin().path()).nodes().size(),
                        Math::addExact);
            }
        }
        // 重试共享同一节点/声明的累计账本，只补一次尚未物化的预留；补丁新增代际已计入scope档案。
        for (var entry : admitted.entrySet()) {
            var total = entry.getValue();
            long materialized = materializedLoops.getOrDefault(entry.getKey(), 0L);
            if (started.getOrDefault(entry.getKey(), 0L) != total.iterations()
                    || materialized > total.nodes())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            expected = Math.addExact(expected, total.nodes() - materialized);
        }
        for (var entry : started.entrySet())
            if (entry.getValue() > 0 && !admitted.containsKey(entry.getKey()))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        if (expected != CheckpointValues.number(resources, "nodes"))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
    }

    static void validateResources(
            merak.graph.ActorAgentGraph root, NodeSnapshotIndex index, Values resources) {
        var graphs = new LinkedHashMap<String, merak.graph.ActorAgentGraph>();
        graphs.put("/", root);
        var iterations = new HashMap<String, Long>();
        iterations.put("/", 0L);
        long maximum = CheckpointValues.number(resources, "nodes");
        var fanOuts = new ArrayList<>(index.fanOutSnapshots().values());
        var loops = new ArrayList<>(index.loopSnapshots().values());
        long expected = root.nodes().size();
        var admittedLoops = new HashMap<Map<String, Object>, Long>();
        for (var raw : CheckpointValues.list(resources, "loops")) {
            var row = CheckpointValues.object(raw);
            admittedLoops.put(
                    Map.of(
                            "node",
                            CheckpointValues.get(row, "node"),
                            "definition",
                            CheckpointValues.text(row, "definition")),
                    CheckpointValues.number(row, "nodes"));
            expected = Math.addExact(expected, CheckpointValues.number(row, "nodes"));
        }
        var resolvedLoops = new HashSet<Map<String, Object>>();
        var startedLoops = new HashMap<Map<String, Object>, Long>();
        int remaining = fanOuts.size() + loops.size();
        while (!fanOuts.isEmpty() || !loops.isEmpty()) {
            var fanOutIterator = fanOuts.iterator();
            while (fanOutIterator.hasNext()) {
                var snapshot = fanOutIterator.next();
                var owner = graphs.get(snapshot.parent().node().path());
                if (owner == null) continue;
                if (snapshot.parent().node().iteration()
                        != iterations.get(snapshot.parent().node().path()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                var node = owner.nodes().get(snapshot.parent().node().nodeId());
                var definition = node == null ? null : node.fanOuts().get(snapshot.definition());
                if (definition == null)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
                if (!snapshot.sealed()
                        || snapshot.expectedChildren() > definition.limits().maxChildren()
                        || (long) snapshot.expectedChildren() * definition.graph().nodes().size()
                                > definition.limits().maxNodes()
                        || snapshot.activeChildren() > definition.limits().maxConcurrency()
                        || snapshot.phase() != FanOutSnapshot.Phase.RUNNING
                                && snapshot.activeChildren() != 0)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                expected =
                        Math.addExact(
                                expected,
                                (long) snapshot.expectedChildren()
                                        * definition.graph().nodes().size());
                if (expected > maximum)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                String prefix = prefix(snapshot.parent(), "expand.") + "/item.";
                for (int i = 0; i < snapshot.expectedChildren(); i++) {
                    String path = prefix + i + "/";
                    if (graphs.put(path, definition.graph()) != null)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                    iterations.put(path, snapshot.parent().node().iteration());
                    if (graphs.size() > maximum + 1)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.LIMIT);
                }
                fanOutIterator.remove();
            }
            var loopIterator = loops.iterator();
            while (loopIterator.hasNext()) {
                var snapshot = loopIterator.next();
                var owner = graphs.get(snapshot.parent().node().path());
                if (owner == null) continue;
                if (snapshot.parent().node().iteration()
                        != iterations.get(snapshot.parent().node().path()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                var node = owner.nodes().get(snapshot.parent().node().nodeId());
                var definition = node == null ? null : node.loops().get(snapshot.definition());
                if (definition == null)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
                var key =
                        Map.<String, Object>of(
                                "node",
                                CheckpointValues.node(snapshot.parent().node()),
                                "definition",
                                snapshot.definition());
                long admitted = admittedLoops.getOrDefault(key, 0L);
                resolvedLoops.add(key);
                startedLoops.merge(key, (long) snapshot.startedIterations(), Math::addExact);
                if (snapshot.startedIterations() > definition.limits().maxIterations()
                        || snapshot.consumedIterations() > definition.limits().maxIterations()
                        || snapshot.admittedNodes()
                                != (long) snapshot.consumedIterations()
                                        * definition.graph().nodes().size()
                        || snapshot.admittedNodes() > admitted
                        || admitted > definition.limits().maxNodes())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                String prefix = prefix(snapshot.parent(), "loop.") + "/iteration.";
                for (int i = 1; i <= snapshot.startedIterations(); i++) {
                    String path = prefix + i + "/";
                    if (graphs.put(path, definition.graph()) != null)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                    iterations.put(path, (long) i);
                    if (graphs.size() > maximum + 1)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.LIMIT);
                }
                loopIterator.remove();
            }
            int next = fanOuts.size() + loops.size();
            if (next == remaining)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            remaining = next;
        }
        if (expected != CheckpointValues.number(resources, "nodes")
                || !resolvedLoops.containsAll(admittedLoops.keySet()))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        for (var raw : CheckpointValues.list(resources, "loops")) {
            var row = CheckpointValues.object(raw);
            var key =
                    Map.of(
                            "node",
                            CheckpointValues.get(row, "node"),
                            "definition",
                            CheckpointValues.text(row, "definition"));
            if (startedLoops.getOrDefault(key, 0L) != CheckpointValues.number(row, "iterations"))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        }
        for (var node : index.snapshots().values()) {
            var graph = graphs.get(node.identity().path());
            if (graph == null
                    || !graph.nodes().containsKey(node.identity().nodeId())
                    || node.identity().iteration() != iterations.get(node.identity().path()))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        }
    }

    private static String prefix(AttemptIdentity parent, String kind) {
        return parent.node().path()
                + kind
                + Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(
                                parent.node()
                                        .nodeId()
                                        .getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + "."
                + parent.id();
    }
}
