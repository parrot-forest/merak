package merak.internal;

import merak.api.*;
import merak.graph.LoopDefinition;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** 仅由同一owner推进的有限循环账本，不调用工厂、谓词或外部代码。 */
final class LoopState {
    record Child(
            AttemptIdentity parent, int iteration, UUID token, String path, Values parameters) {}

    private final AttemptIdentity parent;
    private final LoopDefinition definition;
    private final RunResources resources;
    private final ArrayDeque<LoopResult.Iteration> history = new ArrayDeque<>();
    private final ArrayDeque<Integer> historySizes = new ArrayDeque<>();
    private Values carry, output = Values.empty();
    private LoopSnapshot.Phase phase = LoopSnapshot.Phase.RUNNING;
    private int started, completed, dropped, historyBytes = 2;
    private RunResources.LoopAdmission admission;
    private Child current;
    private String failure;

    static LoopState prepare(
            AttemptIdentity parent,
            int depth,
            LoopDefinition definition,
            LoopRequest request,
            RunResources resources) {
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(resources, "resources");
        if (!parent.node().runId().equals(resources.id())
                || !parent.node().path().endsWith("/")
                || !definition.name().equals(request.definition()))
            throw new InvalidLoopRequestException("Loop owner or declaration mismatch");
        if (depth < 0 || (long) depth + 1 > definition.limits().maxDepth())
            throw new LoopLimitExceededException("Loop depth limit exceeded");
        var state = new LoopState(parent, definition, resources, request.initialState());
        if (request.completedOutput().isPresent()) {
            state.output = request.completedOutput().orElseThrow();
            ExpansionValues.bytes(
                    ExpansionValues.document(state.output), definition.limits().maxOutputBytes());
            state.admission = resources.loopAdmission(parent.node(), definition.name());
            state.phase = LoopSnapshot.Phase.COMPLETED;
        } else state.next();
        return state;
    }

    private LoopState(
            AttemptIdentity parent,
            LoopDefinition definition,
            RunResources resources,
            Values initialState) {
        this.parent = parent;
        this.definition = definition;
        this.resources = resources;
        carry = validate(initialState);
    }

    private Values validate(Values state) {
        var frozen = ExpansionValues.freeze(state);
        ExpansionValues.bytes(
                ExpansionValues.document(frozen), definition.limits().maxStateBytes());
        return frozen;
    }

    private void next() {
        if (started >= definition.limits().maxIterations())
            throw new LoopLimitExceededException("Loop iteration limit exceeded");
        Values parameters =
                definition
                        .graph()
                        .inputSchema()
                        .map(schema -> schema.validateAndFreeze(carry))
                        .orElse(carry);
        BindingResolver.validateParameters(definition.graph(), parameters);
        admission =
                resources.admitLoopIteration(
                        parent.node(),
                        definition.name(),
                        definition.limits(),
                        definition.graph().nodes().size());
        started++;
        String segment =
                Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(parent.node().nodeId().getBytes(StandardCharsets.UTF_8));
        current =
                new Child(
                        parent,
                        started,
                        UUID.randomUUID(),
                        parent.node().path()
                                + "loop."
                                + segment
                                + "."
                                + parent.id()
                                + "/iteration."
                                + started
                                + "/",
                        parameters);
    }

    Child child() {
        if (phase != LoopSnapshot.Phase.RUNNING || current == null)
            throw new IllegalStateException("No active loop iteration");
        return current;
    }

    boolean complete(Child child, LoopStep step) {
        if (phase != LoopSnapshot.Phase.RUNNING || current == null || !current.equals(child))
            return false;
        Objects.requireNonNull(step, "step");
        Values state = validate(step.state());
        Values frozenOutput = ExpansionValues.freeze(step.output());
        ExpansionValues.bytes(
                ExpansionValues.document(frozenOutput), definition.limits().maxOutputBytes());
        var row = new LoopResult.Iteration(child.iteration(), step.action(), state);
        if (definition.limits().maxHistoryEntries() == 0) dropped++;
        else {
            int bytes =
                    ExpansionValues.bytes(
                            row.document(), definition.limits().maxHistoryBytes() - 2);
            while (history.size() >= definition.limits().maxHistoryEntries()
                    || (long) historyBytes + bytes + (history.isEmpty() ? 0 : 1)
                            > definition.limits().maxHistoryBytes()) removeOldest();
            historyBytes += bytes + (history.isEmpty() ? 0 : 1);
            history.addLast(row);
            historySizes.addLast(bytes);
        }
        completed++;
        carry = state;
        output = frozenOutput;
        current = null;
        if (step.action() == LoopStep.Action.FINISH) phase = LoopSnapshot.Phase.COMPLETED;
        else next();
        return true;
    }

    private void removeOldest() {
        history.removeFirst();
        historyBytes -= historySizes.removeFirst() + (history.isEmpty() ? 0 : 1);
        dropped++;
    }

    void fail(Throwable cause) {
        if (phase == LoopSnapshot.Phase.RUNNING) {
            phase = LoopSnapshot.Phase.FAILED;
            failure = CheckpointFailure.type(cause);
            current = null;
        }
    }

    void cancel() {
        if (phase == LoopSnapshot.Phase.RUNNING) {
            phase = LoopSnapshot.Phase.CANCELLED;
            current = null;
        }
    }

    LoopSnapshot snapshot() {
        return new LoopSnapshot(
                parent,
                definition.name(),
                phase,
                started,
                completed,
                history.size(),
                dropped,
                admission.iterations(),
                admission.nodes(),
                Optional.ofNullable(failure));
    }

    LoopResult result() {
        if (phase != LoopSnapshot.Phase.COMPLETED)
            throw new IllegalStateException("Loop has no successful result");
        var result =
                new LoopResult(
                        definition.name(), completed, carry, output, List.copyOf(history), dropped);
        ExpansionValues.bytes(result.toValues().asMap(), definition.limits().maxOutputBytes());
        return result;
    }

    Values checkpoint() {
        return JsonConfiguration.freeze(captureCheckpoint().get());
    }

    java.util.function.Supplier<Values> captureCheckpoint() {
        var child =
                current == null
                        ? List.of()
                        : List.of(
                                Map.of(
                                        "iteration",
                                        current.iteration(),
                                        "token",
                                        current.token().toString(),
                                        "path",
                                        current.path(),
                                        "parameters",
                                        ExpansionValues.document(current.parameters())));
        var data =
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                1,
                                "parent",
                                CheckpointValues.attempt(parent),
                                "phase",
                                phase.name(),
                                "counts",
                                Map.of(
                                        "started",
                                        started,
                                        "completed",
                                        completed,
                                        "dropped",
                                        dropped,
                                        "admittedIterations",
                                        admission.iterations(),
                                        "admittedNodes",
                                        admission.nodes()),
                                "carry",
                                ExpansionValues.document(carry),
                                "output",
                                ExpansionValues.document(output),
                                "history",
                                history.stream().map(LoopResult.Iteration::document).toList(),
                                "current",
                                child,
                                "failure",
                                Optional.ofNullable(failure).stream().toList()));
        return () -> {
            var result = new LinkedHashMap<>(data.asMap());
            result.put("contract", CheckpointValues.contract(definition).asMap());
            return Values.copyOf(result);
        };
    }

    static LoopState restore(
            AttemptIdentity parent,
            LoopDefinition definition,
            RunResources resources,
            Values checkpoint) {
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            CheckpointValues.fields(
                    data,
                    "formatVersion",
                    "parent",
                    "contract",
                    "phase",
                    "counts",
                    "carry",
                    "output",
                    "history",
                    "current",
                    "failure");
            if (CheckpointValues.number(data, "formatVersion") != 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            var previous = CheckpointValues.attempt(CheckpointValues.get(data, "parent"));
            if (parent.ownerEpoch() <= previous.ownerEpoch()
                    || !CheckpointValues.owned(previous, parent.ownerEpoch()).equals(parent)
                    || !parent.node().runId().equals(resources.id()))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            if (!CheckpointValues.contract(definition)
                    .equals(CheckpointValues.object(CheckpointValues.get(data, "contract"))))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            var state =
                    new LoopState(
                            parent,
                            definition,
                            resources,
                            ExpansionValues.fromDocument(CheckpointValues.get(data, "carry")));
            state.output = ExpansionValues.fromDocument(CheckpointValues.get(data, "output"));
            ExpansionValues.bytes(
                    ExpansionValues.document(state.output), definition.limits().maxOutputBytes());
            state.phase = LoopSnapshot.Phase.valueOf(CheckpointValues.text(data, "phase"));
            var counts = CheckpointValues.object(CheckpointValues.get(data, "counts"));
            CheckpointValues.fields(
                    counts,
                    "started",
                    "completed",
                    "dropped",
                    "admittedIterations",
                    "admittedNodes");
            state.started = CheckpointValues.count(counts, "started");
            state.completed = CheckpointValues.count(counts, "completed");
            state.dropped = CheckpointValues.count(counts, "dropped");
            state.admission =
                    new RunResources.LoopAdmission(
                            CheckpointValues.count(counts, "admittedIterations"),
                            CheckpointValues.number(counts, "admittedNodes"));
            var rows = CheckpointValues.list(data, "history");
            if (rows.size() > definition.limits().maxHistoryEntries())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.LIMIT);
            for (var raw : rows) {
                var row = CheckpointValues.object(raw);
                CheckpointValues.fields(row, "number", "action", "state");
                var item =
                        new LoopResult.Iteration(
                                CheckpointValues.count(row, "number"),
                                LoopStep.Action.valueOf(CheckpointValues.text(row, "action")),
                                ExpansionValues.fromDocument(CheckpointValues.get(row, "state")));
                ExpansionValues.bytes(
                        ExpansionValues.document(item.state()),
                        definition.limits().maxStateBytes());
                int bytes =
                        ExpansionValues.bytes(
                                item.document(), definition.limits().maxHistoryBytes() - 2);
                state.historyBytes += bytes + (state.history.isEmpty() ? 0 : 1);
                state.history.addLast(item);
                state.historySizes.addLast(bytes);
            }
            var failure = CheckpointValues.list(data, "failure");
            var current = CheckpointValues.list(data, "current");
            if (failure.size() > 1 || current.size() > 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            state.failure = failure.isEmpty() ? null : (String) failure.get(0);
            if (!current.isEmpty()) {
                var row = CheckpointValues.object(current.get(0));
                CheckpointValues.fields(row, "iteration", "token", "path", "parameters");
                state.current =
                        new Child(
                                parent,
                                CheckpointValues.count(row, "iteration"),
                                UUID.fromString(CheckpointValues.text(row, "token")),
                                CheckpointValues.text(row, "path"),
                                ExpansionValues.fromDocument(
                                        CheckpointValues.get(row, "parameters")));
                String segment =
                        Base64.getUrlEncoder()
                                .withoutPadding()
                                .encodeToString(
                                        parent.node().nodeId().getBytes(StandardCharsets.UTF_8));
                String path =
                        parent.node().path()
                                + "loop."
                                + segment
                                + "."
                                + parent.id()
                                + "/iteration."
                                + state.started
                                + "/";
                Values parameters =
                        definition
                                .graph()
                                .inputSchema()
                                .map(schema -> schema.validateAndFreeze(state.carry))
                                .orElse(state.carry);
                BindingResolver.validateParameters(definition.graph(), parameters);
                if (state.current.iteration() != state.started
                        || !state.current.path().equals(path)
                        || !state.current.parameters().equals(parameters))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
            if (state.started > definition.limits().maxIterations()
                    || state.completed > state.started
                    || (long) state.started - state.completed > 1
                    || (long) state.dropped + state.history.size() != state.completed
                    || state.admission.iterations() < state.started
                    || state.admission.iterations() > definition.limits().maxIterations()
                    || state.admission.nodes()
                            != (long) state.admission.iterations()
                                    * definition.graph().nodes().size()
                    || state.admission.nodes() > definition.limits().maxNodes()
                    || !state.admission.equals(
                            resources.loopAdmission(parent.node(), definition.name()))
                    || !state.history.isEmpty()
                            && state.historyBytes > definition.limits().maxHistoryBytes()
                    || (state.phase == LoopSnapshot.Phase.RUNNING) != (state.current != null)
                    || (state.phase == LoopSnapshot.Phase.FAILED) != (state.failure != null)
                    || state.failure != null && state.failure.isBlank()
                    || state.phase == LoopSnapshot.Phase.COMPLETED
                            && state.started != state.completed
                    || state.phase == LoopSnapshot.Phase.RUNNING
                            && state.started != state.completed + 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            int index = state.dropped;
            for (var row : state.history) {
                if (row.number() != ++index
                        || row.action() == LoopStep.Action.FINISH
                                && (row.number() != state.completed
                                        || state.phase != LoopSnapshot.Phase.COMPLETED))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            }
            if (!state.history.isEmpty()
                    && (!state.history.getLast().state().equals(state.carry)
                            || state.phase == LoopSnapshot.Phase.COMPLETED
                                    && state.history.getLast().action() != LoopStep.Action.FINISH))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            return state;
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }
}
