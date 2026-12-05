package merak.internal;

import merak.api.*;
import merak.graph.GraphBindingManifest;
import merak.graph.GraphStructureCost;
import java.util.*;

/** Owner-only logical operation reservations. Data receipts never own a task, scope or callback. */
final class EvolutionOperations {
    enum State {
        VALIDATING,
        ACCEPTED,
        COMPLETED,
        FAILED
    }

    record Key(String scope, String operationId) {
        Key {
            Objects.requireNonNull(scope);
            Objects.requireNonNull(operationId);
        }
    }

    record Admission(
            long sequence,
            String scope,
            long beforeRevision,
            long afterRevision,
            GraphBindingManifest manifest,
            GraphStructureCost cost,
            long instanceNodes,
            Set<String> retiredRegions) {
        Admission(
                long sequence,
                String scope,
                long beforeRevision,
                long afterRevision,
                GraphBindingManifest manifest,
                GraphStructureCost cost,
                long instanceNodes) {
            this(
                    sequence,
                    scope,
                    beforeRevision,
                    afterRevision,
                    manifest,
                    cost,
                    instanceNodes,
                    Set.of());
        }

        Admission {
            if (sequence < 1 || beforeRevision < 0 || afterRevision < 0 || instanceNodes < 0)
                throw new IllegalArgumentException("Invalid graph admission");
            Objects.requireNonNull(scope);
            Objects.requireNonNull(cost);
            if (instanceNodes > cost.nodes())
                throw new IllegalArgumentException("Invalid graph admission cost");
            retiredRegions = freezeRegions(retiredRegions);
        }
    }

    static final class Entry {
        private final Key key;
        private final String proposalHash, policyHash;
        private final String contentHash;
        private final GraphEvolutionMode mode;
        private final GraphEvolutionRequest request;
        private final AttemptIdentity source;
        private State state = State.VALIDATING;
        private boolean accepted;
        private GraphEvolutionResult receipt;
        private Throwable failure;
        private GraphEvolutionException.Reason restoredFailureReason;
        private Admission admission;

        private Entry(
                Key key, GraphEvolutionRequest request, String policyHash, AttemptIdentity source) {
            this.key = key;
            this.request = request;
            proposalHash = request.proposalHash();
            contentHash = request.contentHash();
            mode = request.mode();
            this.policyHash = policyHash;
            this.source = source;
        }

        Key key() {
            return key;
        }

        String proposalHash() {
            return proposalHash;
        }

        String policyHash() {
            return policyHash;
        }

        String contentHash() {
            return contentHash;
        }

        GraphEvolutionMode mode() {
            return mode;
        }

        GraphEvolutionRequest request() {
            return request;
        }

        AttemptIdentity source() {
            return source;
        }

        State state() {
            return state;
        }

        boolean terminal() {
            return state == State.COMPLETED || state == State.FAILED;
        }

        boolean accepted() {
            return accepted;
        }

        GraphEvolutionResult receipt() {
            return receipt;
        }

        Throwable failure() {
            return failure;
        }

        Optional<GraphEvolutionException.Reason> failureReason() {
            return Optional.ofNullable(reason(this));
        }

        Optional<Admission> admission() {
            return Optional.ofNullable(admission);
        }

        void accept() {
            if (state != State.VALIDATING)
                throw new IllegalStateException("Operation already admitted");
            accepted = true;
            state = State.ACCEPTED;
        }

        void finish(GraphEvolutionResult receipt, Throwable failure) {
            if (terminal()
                    || receipt == null && failure == null
                    || receipt != null && receipt.succeeded() != (failure == null))
                throw new IllegalStateException("Invalid graph operation settlement");
            if (receipt != null && receipt.succeeded()) accepted = true;
            this.receipt = receipt;
            this.failure = failure;
            state = failure == null ? State.COMPLETED : State.FAILED;
        }
    }

    private final Map<Key, Entry> entries = new LinkedHashMap<>();
    private long admissionSequence;

    record Recompiled(merak.graph.ActorAgentGraph graph, Set<String> replacedNodes) {
        Recompiled {
            replacedNodes = Set.copyOf(replacedNodes);
        }
    }

    int size() {
        return entries.size();
    }

    List<Entry> entries() {
        return List.copyOf(entries.values());
    }

    List<Entry> admitted() {
        return entries.values().stream()
                .filter(entry -> entry.admission != null)
                .sorted(Comparator.comparingLong(entry -> entry.admission.sequence()))
                .toList();
    }

    EvolutionOperations snapshot() {
        var copy = new EvolutionOperations();
        copy.admissionSequence = admissionSequence;
        for (var entry : entries.values()) {
            var row = new Entry(entry.key, entry.request, entry.policyHash, entry.source);
            row.state = entry.state;
            row.accepted = entry.accepted;
            row.receipt = entry.receipt;
            row.admission = entry.admission;
            row.restoredFailureReason = reason(entry);
            row.failure =
                    row.restoredFailureReason == null
                            ? null
                            : new GraphEvolutionException(row.restoredFailureReason);
            copy.entries.put(row.key, row);
        }
        return copy;
    }

    merak.graph.ActorAgentGraph recompile(Entry entry, merak.graph.ActorAgentGraph sourceGraph) {
        return recompileDefinition(entry, sourceGraph).graph();
    }

    Recompiled recompileDefinition(Entry entry, merak.graph.ActorAgentGraph sourceGraph) {
        try {
            if (entries.get(entry.key) != entry
                    || !entry.accepted
                    || entry.admission == null
                    || entry.admission.manifest() == null)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            var source = sourceGraph.nodes().get(entry.source.node().nodeId());
            var policy = source == null ? null : source.evolutionPolicy().orElse(null);
            if (policy == null || !policy.contractHash().equals(entry.policyHash))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            merak.graph.ActorAgentGraph graph;
            GraphBindingManifest manifest;
            GraphStructureCost cost;
            Set<String> replaced = Set.of();
            if (entry.mode == GraphEvolutionMode.PATCH_SCOPE) {
                var compiled =
                        policy.compilePatch(
                                entry.request.patch(),
                                compilationBase(sourceGraph, entry.admission.retiredRegions()),
                                true);
                graph = compiled.graph();
                manifest = compiled.manifest();
                cost = compiled.cost();
                replaced = compiled.replacedNodes();
            } else {
                var compiled = policy.compile(entry.request.document(), entry.mode, true);
                graph = compiled.graph();
                manifest = compiled.manifest();
                cost = compiled.cost();
                if (entry.admission.instanceNodes() != graph.nodes().size())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                graph.inputSchema()
                        .ifPresent(schema -> schema.validateAndFreeze(entry.request.parameters()));
            }
            if (!entry.admission.manifest().equals(manifest)
                    || !entry.admission.cost().equals(cost))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            return new Recompiled(graph, replaced);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        }
    }

    Admission prepareAdmission(
            Entry entry,
            String scope,
            long beforeRevision,
            long afterRevision,
            GraphBindingManifest manifest,
            GraphStructureCost cost,
            long instanceNodes) {
        return prepareAdmission(
                entry,
                scope,
                beforeRevision,
                afterRevision,
                manifest,
                cost,
                instanceNodes,
                Set.of());
    }

    Admission prepareAdmission(
            Entry entry,
            String scope,
            long beforeRevision,
            long afterRevision,
            GraphBindingManifest manifest,
            GraphStructureCost cost,
            long instanceNodes,
            Set<String> retiredRegions) {
        if (entries.get(entry.key) != entry
                || entry.state != State.VALIDATING
                || entry.admission != null)
            throw new IllegalStateException("Operation cannot be admitted");
        var admission =
                new Admission(
                        Math.incrementExact(admissionSequence),
                        scope,
                        beforeRevision,
                        afterRevision,
                        manifest,
                        cost,
                        instanceNodes,
                        retiredRegions);
        validateAdmission(entry, admission);
        return admission;
    }

    void admit(Entry entry, Admission admission) {
        if (admission.sequence() != admissionSequence + 1
                || entries.get(entry.key) != entry
                || entry.admission != null
                || entry.state != State.VALIDATING)
            throw new IllegalStateException("Stale graph admission");
        validateAdmission(entry, admission);
        entry.accept();
        entry.admission = admission;
        admissionSequence = admission.sequence();
    }

    private static void validateAdmission(Entry entry, Admission admission) {
        if (entry.source == null
                || admission.manifest() == null && entry.mode != GraphEvolutionMode.PATCH_SCOPE
                || admission.manifest() != null
                        && (!admission.manifest().documentHash().equals(entry.contentHash)
                                || !admission.manifest().policyHash().equals(entry.policyHash)))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
        if (entry.mode == GraphEvolutionMode.PATCH_SCOPE) {
            if (!admission.scope().equals(entry.key.scope())
                    || admission.beforeRevision() != entry.request.expectedTopologyRevision()
                    || admission.beforeRevision() == Long.MAX_VALUE
                    || admission.afterRevision() != admission.beforeRevision() + 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        } else if (!admission.scope().equals(entry.key.scope() + "e." + entry.source.id() + "/")
                || admission.beforeRevision() != 0
                || admission.afterRevision() != 0
                || admission.instanceNodes() < 1
                || !admission.retiredRegions().isEmpty())
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
    }

    Optional<Entry> find(String scope, String operation) {
        return Optional.ofNullable(entries.get(new Key(scope, operation)));
    }

    Optional<Entry> lookup(String scope, GraphEvolutionRequest request, String policyHash) {
        var entry = entries.get(new Key(scope, request.operationId()));
        if (entry != null
                && (!entry.policyHash.equals(policyHash)
                        || !entry.proposalHash.equals(request.proposalHash())))
            throw new GraphEvolutionException(GraphEvolutionException.Reason.IDEMPOTENCY_CONFLICT);
        return Optional.ofNullable(entry);
    }

    Entry reserve(String scope, GraphEvolutionRequest request, String policyHash, int maximum) {
        return reserve(scope, request, policyHash, maximum, null);
    }

    Entry reserve(
            AttemptIdentity source, GraphEvolutionRequest request, String policyHash, int maximum) {
        Objects.requireNonNull(source);
        return reserve(source.node().path(), request, policyHash, maximum, source);
    }

    private Entry reserve(
            String scope,
            GraphEvolutionRequest request,
            String policyHash,
            int maximum,
            AttemptIdentity source) {
        if (entries.size() >= maximum)
            throw new GraphEvolutionException(GraphEvolutionException.Reason.LIMIT);
        var key = new Key(scope, request.operationId());
        var entry = new Entry(key, request, Objects.requireNonNull(policyHash), source);
        if (entries.putIfAbsent(key, entry) != null)
            throw new IllegalStateException("Graph operation must be looked up before reservation");
        return entry;
    }

    private record Image(
            Key key,
            GraphEvolutionRequest request,
            String policyHash,
            AttemptIdentity source,
            State state,
            boolean accepted,
            GraphEvolutionResult receipt,
            Optional<GraphEvolutionException.Reason> failure,
            Admission admission) {}

    java.util.function.Supplier<Values> captureCheckpoint() {
        var rows = new ArrayList<Image>();
        for (var entry : entries.values()) {
            if (entry.source == null || !entry.policyHash.matches("[a-f0-9]{64}"))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            rows.add(
                    new Image(
                            entry.key,
                            entry.request,
                            entry.policyHash,
                            entry.source,
                            entry.state,
                            entry.accepted,
                            entry.receipt,
                            Optional.ofNullable(reason(entry)),
                            entry.admission));
        }
        var captured = List.copyOf(rows);
        long sequence = admissionSequence;
        boolean regions =
                rows.stream()
                        .anyMatch(
                                row ->
                                        row.admission() != null
                                                && !row.admission().retiredRegions().isEmpty());
        return () -> {
            var data = new ArrayList<Object>();
            for (var row : captured) {
                var item =
                        new LinkedHashMap<String, Object>(
                                Map.of(
                                        "scope",
                                        row.key().scope(),
                                        "request",
                                        EvolutionRequestCheckpoint.encode(row.request()),
                                        "proposalHash",
                                        row.request().proposalHash(),
                                        "policyHash",
                                        row.policyHash(),
                                        "source",
                                        CheckpointValues.attempt(row.source()),
                                        "state",
                                        row.state().name(),
                                        "accepted",
                                        row.accepted(),
                                        "receipt",
                                        row.receipt() == null
                                                ? List.of()
                                                : List.of(row.receipt().toValues().asMap()),
                                        "failure",
                                        row.failure().map(Enum::name).stream().toList()));
                if (sequence > 0) {
                    if (row.accepted() != (row.admission() != null))
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    item.put(
                            "admission",
                            row.admission() == null
                                    ? List.of()
                                    : List.of(admissionData(row.admission(), regions)));
                }
                data.add(item);
            }
            var document = new LinkedHashMap<String, Object>();
            document.put("formatVersion", regions ? 3 : sequence == 0 ? 1 : 2);
            document.put("operations", data);
            if (sequence > 0) document.put("admissionSequence", sequence);
            return JsonConfiguration.freeze(Values.copyOf(document));
        };
    }

    Values checkpoint() {
        return captureCheckpoint().get();
    }

    static EvolutionOperations restore(
            UUID runId, long ownerEpoch, Values checkpoint, int maximum) {
        return restore(runId, ownerEpoch - 1, ownerEpoch, checkpoint, maximum);
    }

    static EvolutionOperations restore(
            UUID runId, long savedOwnerEpoch, long ownerEpoch, Values checkpoint, int maximum) {
        try {
            Objects.requireNonNull(runId);
            if (savedOwnerEpoch < 0 || savedOwnerEpoch >= ownerEpoch)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            var data = JsonConfiguration.freeze(checkpoint);
            long version = CheckpointValues.number(data, "formatVersion");
            if (version == 1) CheckpointValues.fields(data, "formatVersion", "operations");
            else if (version == 2 || version == 3)
                CheckpointValues.fields(data, "formatVersion", "operations", "admissionSequence");
            else throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            var rows = CheckpointValues.list(data, "operations");
            if (maximum < 1 || rows.size() > maximum)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.LIMIT);
            var restored = new EvolutionOperations();
            var sequences = new HashSet<Long>();
            long sequence = version == 1 ? 0 : CheckpointValues.number(data, "admissionSequence");
            if (sequence < (version == 1 ? 0 : 1) || sequence > rows.size())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            for (var raw : rows) {
                var row = CheckpointValues.object(raw);
                if (version == 1)
                    CheckpointValues.fields(
                            row,
                            "scope",
                            "request",
                            "proposalHash",
                            "policyHash",
                            "source",
                            "state",
                            "accepted",
                            "receipt",
                            "failure");
                else
                    CheckpointValues.fields(
                            row,
                            "scope",
                            "request",
                            "proposalHash",
                            "policyHash",
                            "source",
                            "state",
                            "accepted",
                            "receipt",
                            "failure",
                            "admission");
                String scope = CheckpointValues.text(row, "scope"),
                        policy = CheckpointValues.text(row, "policyHash");
                var request =
                        EvolutionRequestCheckpoint.decode(CheckpointValues.get(row, "request"));
                var source = CheckpointValues.attempt(CheckpointValues.get(row, "source"));
                var state = State.valueOf(CheckpointValues.text(row, "state"));
                if (!scope.startsWith("/")
                        || !scope.endsWith("/")
                        || !scope.equals(source.node().path())
                        || !source.node().runId().equals(runId)
                        || source.ownerEpoch() > savedOwnerEpoch
                        || !policy.matches("[a-f0-9]{64}")
                        || !request.proposalHash()
                                .equals(CheckpointValues.text(row, "proposalHash")))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                var receipts = CheckpointValues.list(row, "receipt");
                var failures = CheckpointValues.list(row, "failure");
                if (receipts.size() > 1 || failures.size() > 1)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                var receipt =
                        receipts.isEmpty()
                                ? null
                                : GraphEvolutionResult.from(
                                        CheckpointValues.object(receipts.get(0)));
                var failure =
                        failures.isEmpty()
                                ? null
                                : GraphEvolutionException.Reason.valueOf((String) failures.get(0));
                boolean accepted = CheckpointValues.flag(row, "accepted");
                boolean terminal = state == State.COMPLETED || state == State.FAILED;
                if (state == State.VALIDATING && accepted
                        || state == State.ACCEPTED && !accepted
                        || !terminal && (receipt != null || failure != null)
                        || state == State.COMPLETED
                                && (!accepted
                                        || receipt == null
                                        || !receipt.succeeded()
                                        || failure != null)
                        || state == State.FAILED && failure == null
                        || receipt != null
                                && (!receipt.operationId().equals(request.operationId())
                                        || receipt.mode() != request.mode()
                                        || !receipt.documentHash().equals(request.contentHash())
                                        || receipt.succeeded() != (failure == null)
                                        || !receipt.succeeded()
                                                && (request.failurePolicy()
                                                                != GraphEvolutionRequest
                                                                        .FailurePolicy
                                                                        .RETURN_OUTCOME
                                                        || receipt.status()
                                                                != (accepted
                                                                        ? GraphEvolutionResult
                                                                                .Status
                                                                                .EXECUTION_FAILED
                                                                        : GraphEvolutionResult
                                                                                .Status.REJECTED)
                                                        || !receipt.failureReason()
                                                                .equals(
                                                                        Optional.ofNullable(
                                                                                failure)))))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                var entry =
                        restored.reserve(
                                scope,
                                request,
                                policy,
                                maximum,
                                terminal ? source : CheckpointValues.owned(source, ownerEpoch));
                entry.state = state;
                entry.accepted = accepted;
                entry.receipt = receipt;
                entry.failure = failure == null ? null : new GraphEvolutionException(failure);
                entry.restoredFailureReason = failure;
                if (version >= 2) {
                    var admissions = CheckpointValues.list(row, "admission");
                    if (admissions.size() != (accepted ? 1 : 0))
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    if (accepted) {
                        var admission =
                                admission(CheckpointValues.object(admissions.get(0)), version == 3);
                        validateAdmission(entry, admission);
                        if (admission.sequence() > sequence || !sequences.add(admission.sequence()))
                            throw CheckpointValues.invalid(
                                    InvalidCheckpointException.Reason.IDENTITY);
                        entry.admission = admission;
                    }
                }
            }
            if (sequences.size() != sequence
                    || (version == 3)
                            != restored.admitted().stream()
                                    .anyMatch(entry -> !entry.admission.retiredRegions().isEmpty()))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            restored.admissionSequence = sequence;
            var paths = new HashSet<String>();
            var revisions = new HashMap<String, Long>();
            for (var entry : restored.admitted()) {
                var admission = entry.admission;
                if (entry.mode == GraphEvolutionMode.PATCH_SCOPE) {
                    if (admission.beforeRevision() != revisions.getOrDefault(admission.scope(), 0L))
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    revisions.put(admission.scope(), admission.afterRevision());
                } else if (!paths.add(admission.scope()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
            return restored;
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | IllegalStateException
                | NullPointerException
                | ClassCastException
                | NoSuchElementException
                | java.time.DateTimeException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    private static Map<String, Object> admissionData(Admission admission, boolean regions) {
        if (admission.manifest() == null)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "sequence",
                                admission.sequence(),
                                "scope",
                                admission.scope(),
                                "beforeRevision",
                                admission.beforeRevision(),
                                "afterRevision",
                                admission.afterRevision(),
                                "manifest",
                                admission.manifest().toValues().asMap(),
                                "nodes",
                                admission.cost().nodes(),
                                "edges",
                                admission.cost().edges(),
                                "templateDepth",
                                admission.cost().templateDepth(),
                                "instanceNodes",
                                admission.instanceNodes()));
        if (regions) data.put("retiredRegions", List.copyOf(admission.retiredRegions()));
        return data;
    }

    private static Admission admission(Values data, boolean regions) {
        var base = new LinkedHashMap<>(data.asMap());
        if (regions) base.remove("retiredRegions");
        CheckpointValues.fields(
                Values.copyOf(base),
                "sequence",
                "scope",
                "beforeRevision",
                "afterRevision",
                "manifest",
                "nodes",
                "edges",
                "templateDepth",
                "instanceNodes");
        return new Admission(
                CheckpointValues.number(data, "sequence"),
                CheckpointValues.text(data, "scope"),
                CheckpointValues.number(data, "beforeRevision"),
                CheckpointValues.number(data, "afterRevision"),
                GraphBindingManifest.fromValues(
                        CheckpointValues.object(CheckpointValues.get(data, "manifest"))),
                new GraphStructureCost(
                        CheckpointValues.number(data, "nodes"),
                        CheckpointValues.number(data, "edges"),
                        CheckpointValues.count(data, "templateDepth")),
                CheckpointValues.number(data, "instanceNodes"),
                regions ? regions(data) : Set.of());
    }

    static Set<String> freezeRegions(Collection<String> regions) {
        var names = new TreeSet<String>();
        for (String name : regions)
            if (name == null
                    || name.length() > 256
                    || !name.matches("[A-Za-z0-9_.-]+")
                    || !names.add(name))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        return Collections.unmodifiableSet(new LinkedHashSet<>(names));
    }

    static Set<String> regions(Values data) {
        var names =
                CheckpointValues.list(data, "retiredRegions").stream()
                        .map(value -> (String) value)
                        .toList();
        return freezeRegions(names);
    }

    static merak.graph.ActorAgentGraph compilationBase(
            merak.graph.ActorAgentGraph source, Set<String> retired) {
        if (!source.evolutionRegions().keySet().containsAll(retired))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        return retired.isEmpty() ? source : source.withoutEvolutionRegions(retired);
    }

    private static GraphEvolutionException.Reason reason(Entry entry) {
        var failure = entry.failure;
        if (failure == null) return null;
        if (entry.restoredFailureReason != null) return entry.restoredFailureReason;
        return failureReason(failure, entry.accepted);
    }

    static GraphEvolutionException.Reason failureReason(Throwable failure, boolean accepted) {
        if (failure instanceof GraphEvolutionException graph) return graph.reason();
        if (failure instanceof java.util.concurrent.RejectedExecutionException
                || failure instanceof LoopLimitExceededException
                || failure instanceof merak.agent.AgentBudgetExceededException)
            return GraphEvolutionException.Reason.LIMIT;
        if (failure instanceof SecurityException)
            return GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY;
        if (failure instanceof java.util.concurrent.CancellationException
                || failure instanceof InterruptedException)
            return GraphEvolutionException.Reason.CANCELLED;
        if (failure instanceof java.util.concurrent.TimeoutException)
            return GraphEvolutionException.Reason.DEADLINE;
        return accepted
                ? GraphEvolutionException.Reason.EXECUTION_FAILED
                : GraphEvolutionException.Reason.INVALID_DOCUMENT;
    }

    static boolean returnsOutcome(
            GraphEvolutionRequest request, Throwable failure, boolean accepted) {
        if (request.failurePolicy() != GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME)
            return false;
        return switch (failureReason(failure, accepted)) {
            case DISABLED,
                            FORBIDDEN_CAPABILITY,
                            LIMIT,
                            CANCELLED,
                            DEADLINE,
                            STORAGE_UNCERTAIN,
                            STALE_ATTEMPT ->
                    false;
            default -> true;
        };
    }
}
