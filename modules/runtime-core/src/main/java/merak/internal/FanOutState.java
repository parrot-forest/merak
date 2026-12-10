package merak.internal;

import merak.api.*;
import merak.graph.FanOutDefinition;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** 仅由协调owner写入的有限批次账本；不运行工厂、业务任务或创建Actor。 */
final class FanOutState {
    enum Phase {
        RUNNING,
        COMPLETED,
        FAILED,
        CANCELLED
    }

    enum Failure {
        CHILD_FAILED,
        OUTPUT_LIMIT,
        INVALID_OUTPUT
    }

    enum Rejection {
        WRONG_PARENT,
        UNKNOWN_CHILD,
        WRONG_TOKEN,
        NOT_RUNNING,
        DUPLICATE,
        TERMINATED
    }

    record Child(
            AttemptIdentity parent,
            int ordinal,
            String key,
            UUID token,
            String path,
            Values parameters) {
        NodeIdentity node(String nodeId) {
            return new NodeIdentity(
                    parent.node().runId(), path, nodeId, parent.node().iteration(), 0);
        }
    }

    record Outcome(
            int ordinal,
            String key,
            NodeState state,
            Values output,
            Values result,
            Optional<String> failureType) {}

    record Snapshot(
            AttemptIdentity parent,
            int expectedChildren,
            boolean sealed,
            Phase phase,
            int inFlight,
            int completedChildren,
            int failedChildren,
            int retainedOutputBytes,
            Optional<Failure> failure,
            List<Outcome> children) {
        Snapshot {
            children = List.copyOf(children);
        }
    }

    record Transition(Optional<Rejection> rejection, List<Child> cancel, boolean terminal) {
        Transition {
            cancel = List.copyOf(cancel);
        }

        boolean accepted() {
            return rejection.isEmpty();
        }
    }

    private final AttemptIdentity parent;
    private final FanOutDefinition definition;
    private final List<Child> children;
    private final Outcome[] outcomes;
    private final boolean[] recorded;
    private int next, inFlight, completed, failures, retainedBytes;
    private Phase phase;
    private Failure failure;

    static FanOutState prepare(
            AttemptIdentity parent,
            int parentDepth,
            FanOutDefinition definition,
            FanOutRequest request,
            RunResources resources) {
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(resources, "resources");
        if (!definition.name().equals(request.definition()))
            throw new IllegalArgumentException("Unknown fan-out definition");
        if (!resources.id().equals(parent.node().runId()))
            throw new IllegalArgumentException("Fan-out parent and resource owner differ");
        if (!parent.node().path().endsWith("/"))
            throw new IllegalArgumentException("Parent instance path must end in '/'");
        var limits = definition.limits();
        int count = request.items().size();
        if (definition.resultMode() == FanOutDefinition.ResultMode.SINGLE_CHILD && count != 1)
            throw new IllegalArgumentException("Single-child result requires exactly one item");
        if (parentDepth < 0
                || (long) parentDepth + 1 > limits.maxDepth()
                || count > limits.maxChildren())
            throw new IllegalArgumentException("Fan-out child count or depth limit exceeded");
        long nodes = (long) count * definition.graph().nodes().size();
        if (nodes > limits.maxNodes())
            throw new IllegalArgumentException("Fan-out node limit exceeded");
        var keys = new HashSet<String>();
        var children = new ArrayList<Child>(count);
        var encoded = new ArrayList<Object>(count);
        String segment =
                Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(parent.node().nodeId().getBytes(StandardCharsets.UTF_8));
        String prefix = parent.node().path() + "expand." + segment + "." + parent.id() + "/item.";
        for (int ordinal = 0; ordinal < count; ordinal++) {
            var item = request.items().get(ordinal);
            if (!keys.add(item.key()))
                throw new IllegalArgumentException("Duplicate fan-out business key");
            Values parameters =
                    definition
                            .graph()
                            .inputSchema()
                            .map(schema -> schema.validateAndFreeze(item.parameters()))
                            .orElse(item.parameters());
            BindingResolver.validateParameters(definition.graph(), parameters);
            children.add(
                    new Child(
                            parent,
                            ordinal,
                            item.key(),
                            UUID.randomUUID(),
                            prefix + ordinal + "/",
                            parameters));
            encoded.add(
                    Map.of("key", item.key(), "parameters", ExpansionValues.document(parameters)));
        }
        ExpansionValues.bytes(encoded, limits.maxInputBytes());
        if ((long) count + 1 > limits.maxOutputBytes())
            throw new IllegalArgumentException("Fan-out output framing limit exceeded");
        var state = new FanOutState(parent, definition, children);
        resources.admitExpansionNodes((int) nodes);
        return state;
    }

    private FanOutState(AttemptIdentity parent, FanOutDefinition definition, List<Child> children) {
        this.parent = parent;
        this.definition = definition;
        this.children = List.copyOf(children);
        outcomes = new Outcome[children.size()];
        recorded = new boolean[children.size()];
        for (var child : children)
            outcomes[child.ordinal()] =
                    new Outcome(
                            child.ordinal(),
                            child.key(),
                            NodeState.PENDING,
                            Values.empty(),
                            Values.empty(),
                            Optional.empty());
        retainedBytes = 2 + Math.max(0, children.size() - 1);
        phase = children.isEmpty() ? Phase.COMPLETED : Phase.RUNNING;
    }

    List<Child> takeReady(int maximum) {
        if (maximum < 1) throw new IllegalArgumentException("Positive dispatch allowance required");
        var ready = new ArrayList<Child>();
        while (phase == Phase.RUNNING
                && next < children.size()
                && inFlight < definition.limits().maxConcurrency()
                && ready.size() < maximum) {
            var child = children.get(next++);
            outcomes[child.ordinal()] =
                    new Outcome(
                            child.ordinal(),
                            child.key(),
                            NodeState.RUNNING,
                            Values.empty(),
                            Values.empty(),
                            Optional.empty());
            inFlight++;
            ready.add(child);
        }
        return List.copyOf(ready);
    }

    Transition complete(
            Child child,
            MerakJobResult.Status status,
            Values output,
            Values result,
            Throwable cause) {
        Objects.requireNonNull(child, "child");
        Objects.requireNonNull(status, "status");
        if (!parent.equals(child.parent())) return rejected(Rejection.WRONG_PARENT);
        if (child.ordinal() < 0 || child.ordinal() >= children.size())
            return rejected(Rejection.UNKNOWN_CHILD);
        if (!children.get(child.ordinal()).equals(child)) return rejected(Rejection.WRONG_TOKEN);
        if (outcomes[child.ordinal()].state().terminal()) return rejected(Rejection.DUPLICATE);
        if (phase != Phase.RUNNING) return rejected(Rejection.TERMINATED);
        if (outcomes[child.ordinal()].state() != NodeState.RUNNING)
            return rejected(Rejection.NOT_RUNNING);
        if (status == MerakJobResult.Status.SUCCEEDED && cause != null)
            throw new IllegalArgumentException("Successful child cannot carry a failure");
        NodeState state =
                switch (status) {
                    case SUCCEEDED -> NodeState.SUCCEEDED;
                    case FAILED -> NodeState.FAILED;
                    case CANCELLED -> NodeState.CANCELLED;
                    case TIMED_OUT -> NodeState.TIMED_OUT;
                };
        Values frozenOutput = Values.empty(), frozenResult = Values.empty();
        if (status == MerakJobResult.Status.SUCCEEDED)
            try {
                frozenOutput = ExpansionValues.freeze(output);
                frozenResult = ExpansionValues.freeze(result);
            } catch (IllegalArgumentException | NullPointerException invalid) {
                return invalidOutput(child, Failure.INVALID_OUTPUT);
            }
        var type =
                cause == null
                        ? Optional.<String>empty()
                        : Optional.of(CheckpointFailure.type(cause));
        var outcome =
                new Outcome(child.ordinal(), child.key(), state, frozenOutput, frozenResult, type);
        int bytes;
        try {
            bytes =
                    ExpansionValues.bytes(
                            outcomeDocument(outcome),
                            definition.limits().maxOutputBytes() - retainedBytes);
        } catch (IllegalArgumentException tooLarge) {
            return invalidOutput(child, Failure.OUTPUT_LIMIT);
        }
        retainedBytes += bytes;
        outcomes[child.ordinal()] = outcome;
        recorded[child.ordinal()] = true;
        inFlight--;
        completed++;
        if (state != NodeState.SUCCEEDED) {
            failures++;
            if (definition.failurePolicy() == FanOutDefinition.FailurePolicy.FAIL_FAST) {
                phase = Phase.FAILED;
                failure = Failure.CHILD_FAILED;
                return stopOutstanding();
            }
        }
        if (completed == children.size()) phase = Phase.COMPLETED;
        return new Transition(Optional.empty(), List.of(), phase != Phase.RUNNING);
    }

    private Transition invalidOutput(Child child, Failure reason) {
        outcomes[child.ordinal()] =
                new Outcome(
                        child.ordinal(),
                        child.key(),
                        NodeState.FAILED,
                        Values.empty(),
                        Values.empty(),
                        Optional.empty());
        inFlight--;
        completed++;
        failures++;
        phase = Phase.FAILED;
        failure = reason;
        return stopOutstanding();
    }

    Transition cancel() {
        if (phase != Phase.RUNNING)
            return new Transition(Optional.of(Rejection.TERMINATED), List.of(), true);
        phase = Phase.CANCELLED;
        return stopOutstanding();
    }

    private Transition stopOutstanding() {
        var cancel = new ArrayList<Child>();
        for (var child : children) {
            var previous = outcomes[child.ordinal()];
            if (!previous.state().terminal()) {
                if (previous.state() == NodeState.RUNNING) cancel.add(child);
                outcomes[child.ordinal()] =
                        new Outcome(
                                child.ordinal(),
                                child.key(),
                                NodeState.CANCELLED,
                                Values.empty(),
                                Values.empty(),
                                Optional.empty());
            }
        }
        inFlight = 0;
        return new Transition(Optional.empty(), cancel, true);
    }

    private Transition rejected(Rejection reason) {
        return new Transition(Optional.of(reason), List.of(), phase != Phase.RUNNING);
    }

    Snapshot snapshot() {
        return new Snapshot(
                parent,
                children.size(),
                true,
                phase,
                inFlight,
                completed,
                failures,
                retainedBytes,
                Optional.ofNullable(failure),
                Arrays.asList(outcomes.clone()));
    }

    FanOutSnapshot publicSnapshot() {
        return new FanOutSnapshot(
                parent,
                definition.name(),
                children.size(),
                true,
                FanOutSnapshot.Phase.valueOf(phase.name()),
                inFlight,
                completed,
                failures,
                Optional.ofNullable(failure).map(Enum::name));
    }

    Phase phase() {
        return phase;
    }

    List<Child> activeChildren() {
        return children.stream()
                .filter(child -> outcomes[child.ordinal()].state() == NodeState.RUNNING)
                .toList();
    }

    private static Map<String, Object> outcomeDocument(Outcome outcome) {
        return Map.of(
                "ordinal",
                outcome.ordinal(),
                "key",
                outcome.key(),
                "state",
                outcome.state().name(),
                "output",
                ExpansionValues.document(outcome.output()),
                "result",
                ExpansionValues.document(outcome.result()),
                "failureType",
                outcome.failureType().map(List::of).orElseGet(List::of));
    }

    Values checkpoint() {
        return JsonConfiguration.freeze(captureCheckpoint().get());
    }

    java.util.function.Supplier<Values> captureCheckpoint() {
        var rows = new ArrayList<Object>();
        for (var child : children) {
            var outcome = outcomes[child.ordinal()];
            rows.add(
                    Map.of(
                            "ordinal",
                            child.ordinal(),
                            "key",
                            child.key(),
                            "token",
                            child.token().toString(),
                            "path",
                            child.path(),
                            "parameters",
                            ExpansionValues.document(child.parameters()),
                            "recorded",
                            recorded[child.ordinal()],
                            "outcome",
                            CheckpointValues.outcome(
                                    new InputOutcome(
                                            outcome.state(),
                                            outcome.output(),
                                            outcome.result(),
                                            outcome.failureType()))));
        }
        var data =
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                2,
                                "parent",
                                CheckpointValues.attempt(parent),
                                "children",
                                rows,
                                "next",
                                next,
                                "inFlight",
                                inFlight,
                                "completed",
                                completed,
                                "failures",
                                failures,
                                "retainedBytes",
                                retainedBytes,
                                "terminal",
                                Map.of(
                                        "phase",
                                        phase.name(),
                                        "failure",
                                        Optional.ofNullable(failure).map(Enum::name).stream()
                                                .toList())));
        return () -> {
            var result = new LinkedHashMap<>(data.asMap());
            result.put("contract", CheckpointValues.contract(definition).asMap());
            return Values.copyOf(result);
        };
    }

    static FanOutState restore(
            AttemptIdentity parent, FanOutDefinition definition, Values checkpoint) {
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            CheckpointValues.fields(
                    data,
                    "formatVersion",
                    "parent",
                    "contract",
                    "children",
                    "next",
                    "inFlight",
                    "completed",
                    "failures",
                    "retainedBytes",
                    "terminal");
            if (CheckpointValues.number(data, "formatVersion") != 2)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            var previous = CheckpointValues.attempt(CheckpointValues.get(data, "parent"));
            if (parent.ownerEpoch() <= previous.ownerEpoch()
                    || !CheckpointValues.owned(previous, parent.ownerEpoch()).equals(parent))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            if (!CheckpointValues.contract(definition)
                    .equals(CheckpointValues.object(CheckpointValues.get(data, "contract"))))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            var rows = CheckpointValues.list(data, "children");
            var limits = definition.limits();
            if (definition.resultMode() == FanOutDefinition.ResultMode.SINGLE_CHILD
                    && rows.size() != 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            if (rows.size() > limits.maxChildren()
                    || (long) rows.size() * definition.graph().nodes().size() > limits.maxNodes()
                    || (long) rows.size() + 1 > limits.maxOutputBytes())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.LIMIT);
            var children = new ArrayList<Child>();
            var outcomes = new ArrayList<Outcome>();
            var keys = new HashSet<String>();
            var inputs = new ArrayList<Object>();
            var tokens = new HashSet<UUID>();
            String segment =
                    Base64.getUrlEncoder()
                            .withoutPadding()
                            .encodeToString(
                                    parent.node().nodeId().getBytes(StandardCharsets.UTF_8));
            String prefix =
                    parent.node().path() + "expand." + segment + "." + parent.id() + "/item.";
            for (int ordinal = 0; ordinal < rows.size(); ordinal++) {
                var row = CheckpointValues.object(rows.get(ordinal));
                CheckpointValues.fields(
                        row,
                        "ordinal",
                        "key",
                        "token",
                        "path",
                        "parameters",
                        "recorded",
                        "outcome");
                var item =
                        new FanOutItem(
                                CheckpointValues.text(row, "key"),
                                ExpansionValues.fromDocument(
                                        CheckpointValues.get(row, "parameters")));
                var token = UUID.fromString(CheckpointValues.text(row, "token"));
                String path = CheckpointValues.text(row, "path");
                var outcome = CheckpointValues.outcome(CheckpointValues.get(row, "outcome"));
                if (CheckpointValues.number(row, "ordinal") != ordinal
                        || !keys.add(item.key())
                        || !tokens.add(token)
                        || !path.equals(prefix + ordinal + "/"))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                Values parameters =
                        definition
                                .graph()
                                .inputSchema()
                                .map(schema -> schema.validateAndFreeze(item.parameters()))
                                .orElse(item.parameters());
                BindingResolver.validateParameters(definition.graph(), parameters);
                if (!parameters.equals(item.parameters())
                        || outcome.state() != NodeState.PENDING
                                && outcome.state() != NodeState.RUNNING
                                && outcome.state() != NodeState.SUCCEEDED
                                && outcome.state() != NodeState.FAILED
                                && outcome.state() != NodeState.CANCELLED
                                && outcome.state() != NodeState.TIMED_OUT
                        || !outcome.state().terminal() && outcome.failureType().isPresent()
                        || outcome.state() == NodeState.SUCCEEDED
                                && outcome.failureType().isPresent())
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                children.add(new Child(parent, ordinal, item.key(), token, path, parameters));
                outcomes.add(
                        new Outcome(
                                ordinal,
                                item.key(),
                                outcome.state(),
                                outcome.output(),
                                outcome.result(),
                                outcome.failureType()));
                inputs.add(
                        Map.of(
                                "key",
                                item.key(),
                                "parameters",
                                ExpansionValues.document(item.parameters())));
            }
            ExpansionValues.bytes(inputs, limits.maxInputBytes());
            var state = new FanOutState(parent, definition, children);
            state.next = CheckpointValues.count(data, "next");
            state.inFlight = CheckpointValues.count(data, "inFlight");
            state.completed = CheckpointValues.count(data, "completed");
            state.failures = CheckpointValues.count(data, "failures");
            state.retainedBytes = CheckpointValues.count(data, "retainedBytes");
            var terminal = CheckpointValues.object(CheckpointValues.get(data, "terminal"));
            CheckpointValues.fields(terminal, "phase", "failure");
            var failure = CheckpointValues.list(terminal, "failure");
            if (failure.size() > 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            state.phase = Phase.valueOf(CheckpointValues.text(terminal, "phase"));
            state.failure = failure.isEmpty() ? null : Failure.valueOf((String) failure.get(0));
            int running = 0,
                    succeeded = 0,
                    definiteFailures = 0,
                    terminalCount = 0,
                    recordedCount = 0,
                    unrecordedFailures = 0;
            long exactBytes = 2L + Math.max(0, children.size() - 1);
            for (int i = 0; i < outcomes.size(); i++) {
                var row = outcomes.get(i);
                state.outcomes[i] = row;
                if (row.state() == NodeState.RUNNING) running++;
                if (row.state() == NodeState.SUCCEEDED) succeeded++;
                if (row.state() == NodeState.FAILED || row.state() == NodeState.TIMED_OUT)
                    definiteFailures++;
                if (row.state().terminal()) terminalCount++;
                boolean recorded =
                        CheckpointValues.flag(CheckpointValues.object(rows.get(i)), "recorded");
                state.recorded[i] = recorded;
                if (recorded) {
                    if (!row.state().terminal() || i >= state.next)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    recordedCount++;
                    exactBytes +=
                            ExpansionValues.bytes(outcomeDocument(row), limits.maxOutputBytes());
                } else {
                    if (row.output().size() != 0
                            || row.output().defaultValue() != null
                            || row.result().size() != 0
                            || row.result().defaultValue() != null
                            || row.failureType().isPresent()
                            || row.state() == NodeState.SUCCEEDED
                            || row.state() == NodeState.TIMED_OUT)
                        throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    if (row.state() == NodeState.FAILED) {
                        unrecordedFailures++;
                        if (i >= state.next)
                            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                    }
                }
                if (state.phase == Phase.RUNNING
                        && (i < state.next
                                ? row.state() == NodeState.PENDING
                                : row.state() != NodeState.PENDING))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            }
            if (state.next > children.size()
                    || state.completed > state.next
                    || state.failures > state.completed
                    || state.completed != succeeded + state.failures
                    || state.failures < definiteFailures
                    || state.retainedBytes != exactBytes
                    || state.retainedBytes > limits.maxOutputBytes()
                    || state.inFlight != running
                    || state.inFlight > limits.maxConcurrency()
                    || state.completed != recordedCount + unrecordedFailures
                    || unrecordedFailures
                            != (state.failure == Failure.OUTPUT_LIMIT
                                            || state.failure == Failure.INVALID_OUTPUT
                                    ? 1
                                    : 0)
                    || state.phase == Phase.RUNNING
                            && (state.completed != terminalCount
                                    || state.completed + running != state.next
                                    || state.failure != null
                                    || children.isEmpty())
                    || state.phase != Phase.RUNNING
                            && (running != 0 || terminalCount != children.size())
                    || state.phase == Phase.COMPLETED
                            && (state.completed != children.size()
                                    || state.next != children.size()
                                    || state.failure != null)
                    || (state.phase == Phase.FAILED) != (state.failure != null))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            return state;
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }
}
