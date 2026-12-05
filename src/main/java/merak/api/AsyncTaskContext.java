package merak.api;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** 不持有可变TaskContext的输入快照；Values及业务对象沿用浅快照合同。 */
public final class AsyncTaskContext {
    private final AttemptIdentity attempt;
    private final Values parameters, boundInputs, output, result, inheritedResult;
    private final Map<String, Values> inputs;
    private final BooleanSupplier cancelled;
    private final Function<Runnable, CancellationRegistration> cancellation;
    private final BooleanSupplier cancellationAcknowledgement;
    private final java.util.Set<String> allowedBranches;
    private final Map<String, InputOutcome> inputOutcomes;
    private final java.util.Optional<String> joinWinner;
    private final java.util.Set<String> allowedFanOuts;
    private final java.util.Set<String> allowedLoops;
    private final TaskEventSink events;

    public AsyncTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            Values boundInputs,
            Map<String, Values> inputs,
            Values output,
            Values result,
            Values inheritedResult,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation) {
        this(
                attempt,
                parameters,
                boundInputs,
                inputs,
                output,
                result,
                inheritedResult,
                cancelled,
                cancellation,
                () -> false);
    }

    public AsyncTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            Values boundInputs,
            Map<String, Values> inputs,
            Values output,
            Values result,
            Values inheritedResult,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier cancellationAcknowledgement) {
        this(
                attempt,
                parameters,
                boundInputs,
                inputs,
                output,
                result,
                inheritedResult,
                cancelled,
                cancellation,
                cancellationAcknowledgement,
                java.util.Set.of(),
                Map.of(),
                java.util.Optional.empty());
    }

    public AsyncTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            Values boundInputs,
            Map<String, Values> inputs,
            Values output,
            Values result,
            Values inheritedResult,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier cancellationAcknowledgement,
            java.util.Set<String> allowedBranches,
            Map<String, InputOutcome> inputOutcomes,
            java.util.Optional<String> joinWinner) {
        this(
                attempt,
                parameters,
                boundInputs,
                inputs,
                output,
                result,
                inheritedResult,
                cancelled,
                cancellation,
                cancellationAcknowledgement,
                allowedBranches,
                inputOutcomes,
                joinWinner,
                java.util.Set.of());
    }

    public AsyncTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            Values boundInputs,
            Map<String, Values> inputs,
            Values output,
            Values result,
            Values inheritedResult,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier cancellationAcknowledgement,
            java.util.Set<String> allowedBranches,
            Map<String, InputOutcome> inputOutcomes,
            java.util.Optional<String> joinWinner,
            java.util.Set<String> allowedFanOuts) {
        this(
                attempt,
                parameters,
                boundInputs,
                inputs,
                output,
                result,
                inheritedResult,
                cancelled,
                cancellation,
                cancellationAcknowledgement,
                allowedBranches,
                inputOutcomes,
                joinWinner,
                allowedFanOuts,
                java.util.Set.of());
    }

    public AsyncTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            Values boundInputs,
            Map<String, Values> inputs,
            Values output,
            Values result,
            Values inheritedResult,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier cancellationAcknowledgement,
            java.util.Set<String> allowedBranches,
            Map<String, InputOutcome> inputOutcomes,
            java.util.Optional<String> joinWinner,
            java.util.Set<String> allowedFanOuts,
            java.util.Set<String> allowedLoops) {
        this(
                attempt,
                parameters,
                boundInputs,
                inputs,
                output,
                result,
                inheritedResult,
                cancelled,
                cancellation,
                cancellationAcknowledgement,
                allowedBranches,
                inputOutcomes,
                joinWinner,
                allowedFanOuts,
                allowedLoops,
                TaskEventSink.unavailable());
    }

    public AsyncTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            Values boundInputs,
            Map<String, Values> inputs,
            Values output,
            Values result,
            Values inheritedResult,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier cancellationAcknowledgement,
            java.util.Set<String> allowedBranches,
            Map<String, InputOutcome> inputOutcomes,
            java.util.Optional<String> joinWinner,
            java.util.Set<String> allowedFanOuts,
            java.util.Set<String> allowedLoops,
            TaskEventSink events) {
        this.attempt = Objects.requireNonNull(attempt, "attempt");
        this.parameters = Objects.requireNonNull(parameters, "parameters");
        this.boundInputs = Objects.requireNonNull(boundInputs, "boundInputs");
        var copy = new LinkedHashMap<String, Values>();
        Objects.requireNonNull(inputs, "inputs")
                .forEach(
                        (key, value) ->
                                copy.put(
                                        Objects.requireNonNull(key, "input name"),
                                        Objects.requireNonNull(value, "input")));
        this.inputs = Collections.unmodifiableMap(copy);
        this.output = Objects.requireNonNull(output, "output");
        this.result = Objects.requireNonNull(result, "result");
        this.inheritedResult = Objects.requireNonNull(inheritedResult, "inheritedResult");
        this.cancelled = Objects.requireNonNull(cancelled, "cancelled");
        this.cancellation = Objects.requireNonNull(cancellation, "cancellation");
        this.cancellationAcknowledgement =
                Objects.requireNonNull(cancellationAcknowledgement, "cancellationAcknowledgement");
        this.allowedBranches = java.util.Set.copyOf(allowedBranches);
        this.inputOutcomes = Collections.unmodifiableMap(new LinkedHashMap<>(inputOutcomes));
        this.joinWinner = Objects.requireNonNull(joinWinner, "joinWinner");
        this.allowedFanOuts = java.util.Set.copyOf(allowedFanOuts);
        this.allowedLoops = java.util.Set.copyOf(allowedLoops);
        this.events = Objects.requireNonNull(events, "events");
    }

    public AttemptIdentity attemptIdentity() {
        return attempt;
    }

    public TaskEventSink events() {
        return events;
    }

    public TaskStateAccess state() {
        return events.state();
    }

    public GraphEvolutionAccess evolution() {
        return events.evolution();
    }

    public AsyncTaskControl control() {
        return new AsyncTaskControl(attempt, cancelled, cancellation, cancellationAcknowledgement);
    }

    public java.util.UUID jobId() {
        return attempt.node().runId();
    }

    public String nodeId() {
        return attempt.node().nodeId();
    }

    public Values parameters() {
        return parameters;
    }

    public Values boundInputs() {
        return boundInputs;
    }

    public Map<String, Values> inputs() {
        return inputs;
    }

    public Values input(String predecessor) {
        Values value = inputs.get(predecessor);
        if (value == null) throw new NoSuchElementException("Not a predecessor: " + predecessor);
        return value;
    }

    public Values output() {
        return output;
    }

    public Values result() {
        return result;
    }

    public Values inheritedResult() {
        return inheritedResult;
    }

    public java.util.Set<String> allowedBranches() {
        return allowedBranches;
    }

    public Map<String, InputOutcome> inputOutcomes() {
        return inputOutcomes;
    }

    public java.util.Optional<String> joinWinner() {
        return joinWinner;
    }

    public java.util.Set<String> allowedFanOuts() {
        return allowedFanOuts;
    }

    public java.util.Set<String> allowedLoops() {
        return allowedLoops;
    }

    public boolean isCancelled() {
        return cancelled.getAsBoolean() || Thread.currentThread().isInterrupted();
    }

    public void checkCancelled() throws InterruptedException {
        if (isCancelled()) throw new InterruptedException("Async attempt cancelled");
    }

    public CancellationRegistration onCancellation(Runnable action) {
        return cancellation.apply(Objects.requireNonNull(action, "action"));
    }

    /** 仅在SDK确认外部操作已停止后调用。请求取消或Future.cancel本身不足以确认；首次释放返回true。 */
    public boolean acknowledgeCancellation() {
        return cancelled.getAsBoolean() && cancellationAcknowledgement.getAsBoolean();
    }
}
