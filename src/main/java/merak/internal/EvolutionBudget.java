package merak.internal;

import merak.api.*;
import merak.graph.GraphEvolutionLimits;
import merak.graph.GraphStructureCost;
import java.util.*;

/** 原owner的有限累计账本；只持纯数据，不持图、工厂、任务或回调。 */
final class EvolutionBudget {
    enum ValidationKind {
        PREPARE,
        STOP
    }

    record Validation(
            long ordinal,
            AttemptIdentity source,
            long topologyRevision,
            String policyHash,
            ValidationKind kind) {
        Validation {
            Objects.requireNonNull(source);
            Objects.requireNonNull(policyHash);
            Objects.requireNonNull(kind);
            if (ordinal < 1 || topologyRevision < 0 || !policyHash.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("Invalid evolution validation source");
        }
    }

    private record State(
            long validations,
            long proposals,
            long applied,
            long bytes,
            long nodes,
            long edges,
            long segments,
            long rewrites,
            int scopeDepth,
            int templateDepth,
            long generation) {}

    record Candidate(State before, State after) {}

    private State state = new State(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private final List<Validation> validations = new ArrayList<>();
    private long holdIssues;

    synchronized List<Validation> validationSources() {
        return List.copyOf(validations);
    }

    synchronized boolean accountedValidations() {
        return state.validations() - state.proposals() == validations.size();
    }

    synchronized long holdIssues() {
        return holdIssues;
    }

    synchronized void recordHoldIssues(long total) {
        if (total < holdIssues || total > Integer.MAX_VALUE)
            throw new IllegalStateException("Invalid cumulative hold count");
        holdIssues = total;
    }

    synchronized boolean used() {
        return state.validations() != 0 || holdIssues != 0;
    }

    synchronized long segments() {
        return state.segments();
    }

    synchronized void checkProposal(GraphEvolutionLimits limits, long bytes) {
        if (bytes < 0
                || state.proposals() >= limits.maxOperationsPerRun()
                || state.validations() >= limits.maxValidationAttempts()
                || bytes > limits.maxTotalDocumentBytes() - state.bytes()) throw limit();
    }

    synchronized void propose(GraphEvolutionLimits limits, long bytes) {
        checkProposal(limits, bytes);
        var s = state;
        state =
                new State(
                        s.validations() + 1,
                        s.proposals() + 1,
                        s.applied(),
                        s.bytes() + bytes,
                        s.nodes(),
                        s.edges(),
                        s.segments(),
                        s.rewrites(),
                        s.scopeDepth(),
                        s.templateDepth(),
                        s.generation());
    }

    synchronized void validate(GraphEvolutionLimits limits) {
        if (state.validations() >= limits.maxValidationAttempts()) throw limit();
        var s = state;
        state =
                new State(
                        s.validations() + 1,
                        s.proposals(),
                        s.applied(),
                        s.bytes(),
                        s.nodes(),
                        s.edges(),
                        s.segments(),
                        s.rewrites(),
                        s.scopeDepth(),
                        s.templateDepth(),
                        s.generation());
    }

    synchronized void validate(
            GraphEvolutionLimits limits,
            AttemptIdentity source,
            long revision,
            String policyHash,
            ValidationKind kind) {
        var record = new Validation(state.validations() + 1, source, revision, policyHash, kind);
        validate(limits);
        validations.add(record);
    }

    synchronized Candidate candidate(
            GraphEvolutionLimits limits,
            GraphStructureCost cost,
            GraphEvolutionMode mode,
            int parentDepth,
            long generation) {
        var s = state;
        boolean segment = mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH;
        long depth =
                (long) parentDepth
                        + (mode == GraphEvolutionMode.PATCH_SCOPE || segment ? 0 : 1)
                        + cost.templateDepth()
                        - 1;
        if (parentDepth < 0
                || generation < 0
                || depth > limits.maxDepth()
                || s.applied() >= s.proposals()
                || cost.nodes() > limits.maxTotalNodes() - s.nodes()
                || cost.edges() > limits.maxTotalEdges() - s.edges()
                || segment && s.segments() >= limits.maxSegments()) throw limit();
        return new Candidate(
                s,
                new State(
                        s.validations(),
                        s.proposals(),
                        s.applied() + 1,
                        s.bytes(),
                        s.nodes() + cost.nodes(),
                        s.edges() + cost.edges(),
                        s.segments() + (segment ? 1 : 0),
                        s.rewrites() + (mode == GraphEvolutionMode.REWRITE_SELF ? 1 : 0),
                        Math.max(s.scopeDepth(), (int) depth),
                        Math.max(s.templateDepth(), cost.templateDepth()),
                        Math.max(s.generation(), generation)));
    }

    synchronized void apply(Candidate candidate) {
        if (candidate.before() != state)
            throw new IllegalStateException("Stale evolution budget candidate");
        state = candidate.after();
    }

    synchronized GraphEvolutionUsage snapshot(
            UUID id, long admitted, long attempts, long reserved, boolean sealed) {
        var s = state;
        return new GraphEvolutionUsage(
                id,
                s.validations(),
                s.proposals(),
                s.applied(),
                s.bytes(),
                s.nodes(),
                s.edges(),
                s.segments(),
                s.rewrites(),
                s.scopeDepth(),
                s.templateDepth(),
                s.generation(),
                admitted,
                attempts,
                reserved,
                sealed);
    }

    synchronized Values checkpoint() {
        var s = state;
        var data =
                new LinkedHashMap<String, Object>(
                        Map.ofEntries(
                                Map.entry("formatVersion", 1),
                                Map.entry("validations", s.validations()),
                                Map.entry("proposals", s.proposals()),
                                Map.entry("applied", s.applied()),
                                Map.entry("bytes", s.bytes()),
                                Map.entry("nodes", s.nodes()),
                                Map.entry("edges", s.edges()),
                                Map.entry("segments", s.segments()),
                                Map.entry("rewrites", s.rewrites()),
                                Map.entry("scopeDepth", s.scopeDepth()),
                                Map.entry("templateDepth", s.templateDepth()),
                                Map.entry("generation", s.generation())));
        if (!validations.isEmpty() || holdIssues != 0) {
            if (!accountedValidations())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            data.put("formatVersion", 2);
            data.put(
                    "validationSources",
                    validations.stream()
                            .map(
                                    record ->
                                            Map.of(
                                                    "ordinal",
                                                    record.ordinal(),
                                                    "source",
                                                    CheckpointValues.attempt(record.source()),
                                                    "topologyRevision",
                                                    record.topologyRevision(),
                                                    "policyHash",
                                                    record.policyHash(),
                                                    "kind",
                                                    record.kind().name()))
                            .toList());
        }
        if (holdIssues != 0) {
            data.put("formatVersion", 3);
            data.put("holdIssues", holdIssues);
        }
        return JsonConfiguration.freeze(Values.copyOf(data));
    }

    static EvolutionBudget restore(Values checkpoint) {
        var data = JsonConfiguration.freeze(checkpoint);
        long version = CheckpointValues.number(data, "formatVersion");
        var counters = new LinkedHashMap<>(data.asMap());
        if (version == 2 || version == 3) counters.remove("validationSources");
        if (version == 3) counters.remove("holdIssues");
        CheckpointValues.fields(
                Values.copyOf(counters),
                "formatVersion",
                "validations",
                "proposals",
                "applied",
                "bytes",
                "nodes",
                "edges",
                "segments",
                "rewrites",
                "scopeDepth",
                "templateDepth",
                "generation");
        if (version < 1 || version > 3)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        var s =
                new State(
                        CheckpointValues.count(data, "validations"),
                        CheckpointValues.count(data, "proposals"),
                        CheckpointValues.count(data, "applied"),
                        CheckpointValues.count(data, "bytes"),
                        CheckpointValues.count(data, "nodes"),
                        CheckpointValues.count(data, "edges"),
                        CheckpointValues.count(data, "segments"),
                        CheckpointValues.count(data, "rewrites"),
                        CheckpointValues.count(data, "scopeDepth"),
                        CheckpointValues.count(data, "templateDepth"),
                        CheckpointValues.number(data, "generation"));
        if (s.proposals() > s.validations()
                || s.applied() > s.proposals()
                || s.segments() > s.applied()
                || s.rewrites() > s.applied() - s.segments()
                || s.generation() < 0
                || s.scopeDepth() > 64
                || s.templateDepth() > 64
                || s.templateDepth() > s.scopeDepth() + 1
                || s.proposals() == 0 && s.bytes() != 0
                || s.applied() == 0
                        && (s.nodes() != 0
                                || s.edges() != 0
                                || s.scopeDepth() != 0
                                || s.templateDepth() != 0
                                || s.generation() != 0)
                || s.applied() > 0 && s.templateDepth() == 0)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        var restored = new EvolutionBudget();
        restored.state = s;
        if (version == 3) {
            restored.holdIssues = CheckpointValues.count(data, "holdIssues");
            if (restored.holdIssues == 0)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        }
        if (version == 2 || version == 3) {
            var rows = CheckpointValues.list(data, "validationSources");
            if (version == 2 && rows.isEmpty() || rows.size() != s.validations() - s.proposals())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            long previous = 0;
            try {
                for (var raw : rows) {
                    var row = CheckpointValues.object(raw);
                    CheckpointValues.fields(
                            row, "ordinal", "source", "topologyRevision", "policyHash", "kind");
                    var validation =
                            new Validation(
                                    CheckpointValues.number(row, "ordinal"),
                                    CheckpointValues.attempt(CheckpointValues.get(row, "source")),
                                    CheckpointValues.number(row, "topologyRevision"),
                                    CheckpointValues.text(row, "policyHash"),
                                    ValidationKind.valueOf(CheckpointValues.text(row, "kind")));
                    if (validation.ordinal() <= previous || validation.ordinal() > s.validations())
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    restored.validations.add(validation);
                    previous = validation.ordinal();
                }
            } catch (InvalidCheckpointException failure) {
                throw failure;
            } catch (IllegalArgumentException | NullPointerException failure) {
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            }
        }
        return restored;
    }

    private static GraphEvolutionException limit() {
        return new GraphEvolutionException(GraphEvolutionException.Reason.LIMIT);
    }
}
