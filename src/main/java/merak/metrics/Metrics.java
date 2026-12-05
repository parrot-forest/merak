package merak.metrics;

import merak.api.MerakJobResult;
import merak.api.CompletionRejection;
import merak.api.DurabilityException;
import merak.api.NodeState;
import merak.api.RunEvent;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** 常数空间的进程内累计指标；快照只读，各计数器为瞬时读取而非事务视图。 */
public class Metrics {
    private final LongAdder submissions = new LongAdder(),
            rejected = new LongAdder(),
            compileFailures = new LongAdder();
    private final LongAdder compileNanos = new LongAdder(),
            queueNanos = new LongAdder(),
            executionNanos = new LongAdder();
    private final LongAdder nodesStarted = new LongAdder(), nodesFailed = new LongAdder();
    private final LongAdder callbackFailures = new LongAdder(), diagnosticDrops = new LongAdder();
    private final Map<MerakJobResult.Status, LongAdder> terminal =
            new EnumMap<>(MerakJobResult.Status.class);
    private final LongAdder retries = new LongAdder(), skipped = new LongAdder();
    private final LongAdder durableSuspensions = new LongAdder(),
            durableOwnerFailures = new LongAdder();
    private final Map<NodeState, LongAdder> waits = new EnumMap<>(NodeState.class);
    private final Map<CompletionRejection, LongAdder> completionRejections =
            new EnumMap<>(CompletionRejection.class);
    private final LongAdder storageAccepted = new LongAdder(),
            storageRejected = new LongAdder(),
            storageCompleted = new LongAdder(),
            storageFailures = new LongAdder();
    private final LongAdder storageQueueNanos = new LongAdder(),
            storageOperationNanos = new LongAdder();
    private final Map<DurabilityException.Reason, LongAdder> storageReasons =
            new EnumMap<>(DurabilityException.Reason.class);
    private final Map<
                    merak.api.GraphEvolutionMode,
                    Map<merak.api.GraphEvolutionSnapshot.Phase, LongAdder>>
            evolution = new EnumMap<>(merak.api.GraphEvolutionMode.class);
    private final Map<merak.api.GraphEvolutionException.Reason, LongAdder> evolutionReasons =
            new EnumMap<>(merak.api.GraphEvolutionException.Reason.class);

    public Metrics() {
        for (var status : MerakJobResult.Status.values()) terminal.put(status, new LongAdder());
        for (var state :
                new NodeState[] {
                    NodeState.ASYNC_WAIT, NodeState.CHILD_WAIT, NodeState.WAITING_EVENT
                }) waits.put(state, new LongAdder());
        for (var reason : CompletionRejection.values())
            completionRejections.put(reason, new LongAdder());
        for (var reason : DurabilityException.Reason.values())
            storageReasons.put(reason, new LongAdder());
        for (var mode : merak.api.GraphEvolutionMode.values()) {
            var phases =
                    new EnumMap<merak.api.GraphEvolutionSnapshot.Phase, LongAdder>(
                            merak.api.GraphEvolutionSnapshot.Phase.class);
            for (var phase : merak.api.GraphEvolutionSnapshot.Phase.values())
                phases.put(phase, new LongAdder());
            evolution.put(mode, phases);
        }
        for (var reason : merak.api.GraphEvolutionException.Reason.values())
            evolutionReasons.put(reason, new LongAdder());
    }

    public static Metrics create() {
        return new Metrics();
    }

    public void onSubmission() {
        submissions.increment();
    }

    public void onRejected() {
        rejected.increment();
    }

    public void onCompilation(long nanos, boolean success) {
        compileNanos.add(Math.max(0, nanos));
        if (!success) compileFailures.increment();
    }

    public void onTerminal(MerakJobResult.Status status) {
        terminal.get(status).increment();
    }

    public void onNodeStart(long queuedNanos) {
        nodesStarted.increment();
        queueNanos.add(Math.max(0, queuedNanos));
    }

    public void onNodeFinish(long nanos, boolean success) {
        executionNanos.add(Math.max(0, nanos));
        if (!success) nodesFailed.increment();
    }

    public void onCallbackFailure() {
        callbackFailures.increment();
    }

    public void onDiagnosticDrop() {
        diagnosticDrops.increment();
    }

    public void onDurableSuspension() {
        durableSuspensions.increment();
    }

    public void onDurableOwnerFailure() {
        durableOwnerFailures.increment();
    }

    /** Called only when the journal publishes a memory event or confirms a durable event. */
    public void onPublishedEvent(RunEvent event) {
        if (event.kind() == RunEvent.Kind.TASK_EVENT)
            event.taskEvent()
                    .filter(
                            task ->
                                    task.namespace().equals("merak.graph")
                                            && task.type().equals("EVOLUTION"))
                    .ifPresent(
                            task -> {
                                try {
                                    var data = task.metadata();
                                    var mode =
                                            merak.api.GraphEvolutionMode.valueOf(
                                                    data.require("mode", String.class));
                                    var phase =
                                            merak.api.GraphEvolutionSnapshot.Phase.valueOf(
                                                    data.require("phase", String.class));
                                    var reasons = data.require("reason", java.util.List.class);
                                    if (reasons.size() > 1) return;
                                    var reason =
                                            reasons.isEmpty()
                                                    ? null
                                                    : merak.api.GraphEvolutionException.Reason
                                                            .valueOf((String) reasons.get(0));
                                    evolution.get(mode).get(phase).increment();
                                    if (reason != null) evolutionReasons.get(reason).increment();
                                } catch (IllegalArgumentException
                                        | ClassCastException
                                        | java.util.NoSuchElementException invalid) {
                                }
                            });
        if (event.kind() == RunEvent.Kind.COMPLETION_REJECTED)
            event.rejection().ifPresent(reason -> completionRejections.get(reason).increment());
        if (event.kind() != RunEvent.Kind.NODE_STATE) return;
        switch (event.state()) {
            case "RETRY_WAIT" -> retries.increment();
            case "SKIPPED" -> skipped.increment();
            case "ASYNC_WAIT" -> waits.get(NodeState.ASYNC_WAIT).increment();
            case "CHILD_WAIT" -> waits.get(NodeState.CHILD_WAIT).increment();
            case "WAITING_EVENT" -> waits.get(NodeState.WAITING_EVENT).increment();
            default -> {}
        }
    }

    public void onStorageAccepted() {
        storageAccepted.increment();
    }

    public void onStorageRejected() {
        storageRejected.increment();
    }

    public void onStorageStart(long queuedNanos) {
        storageQueueNanos.add(Math.max(0, queuedNanos));
    }

    public void onStorageFinish(long nanos, Throwable failure) {
        storageCompleted.increment();
        storageOperationNanos.add(Math.max(0, nanos));
        if (failure != null) {
            storageFailures.increment();
            var reason =
                    failure instanceof DurabilityException known
                            ? known.reason()
                            : DurabilityException.Reason.UNAVAILABLE;
            storageReasons.get(reason).increment();
        }
    }

    private static <E extends Enum<E>> Map<E, Long> values(
            Map<E, LongAdder> source, Class<E> type) {
        Map<E, Long> result = new EnumMap<>(type);
        source.forEach((key, value) -> result.put(key, value.sum()));
        return result;
    }

    public Snapshot snapshot() {
        Map<MerakJobResult.Status, Long> counts = new EnumMap<>(MerakJobResult.Status.class);
        terminal.forEach((status, count) -> counts.put(status, count.sum()));
        return new Snapshot(
                submissions.sum(),
                rejected.sum(),
                compileFailures.sum(),
                counts,
                nodesStarted.sum(),
                nodesFailed.sum(),
                compileNanos.sum(),
                queueNanos.sum(),
                executionNanos.sum(),
                callbackFailures.sum(),
                diagnosticDrops.sum(),
                new ControlSnapshot(
                        retries.sum(),
                        skipped.sum(),
                        values(waits, NodeState.class),
                        values(completionRejections, CompletionRejection.class),
                        durableSuspensions.sum(),
                        durableOwnerFailures.sum()),
                new StorageSnapshot(
                        storageAccepted.sum(),
                        storageRejected.sum(),
                        storageCompleted.sum(),
                        storageFailures.sum(),
                        storageQueueNanos.sum(),
                        storageOperationNanos.sum(),
                        values(storageReasons, DurabilityException.Reason.class)));
    }

    public record ControlSnapshot(
            long retries,
            long skippedNodes,
            Map<NodeState, Long> waits,
            Map<CompletionRejection, Long> completionRejections,
            long durableSuspensions,
            long durableOwnerFailures) {
        public ControlSnapshot {
            waits = Map.copyOf(waits);
            completionRejections = Map.copyOf(completionRejections);
        }
    }

    public record StorageSnapshot(
            long accepted,
            long rejected,
            long completed,
            long failures,
            long queueNanos,
            long operationNanos,
            Map<DurabilityException.Reason, Long> failuresByReason) {
        public StorageSnapshot {
            failuresByReason = Map.copyOf(failuresByReason);
        }
    }

    /** 固定枚举维度；无runId、scope、hash、操作ID或任务名标签。 */
    public record GraphEvolutionMetrics(
            Map<merak.api.GraphEvolutionMode, Map<merak.api.GraphEvolutionSnapshot.Phase, Long>>
                    phases,
            Map<merak.api.GraphEvolutionException.Reason, Long> failuresByReason) {
        public GraphEvolutionMetrics {
            var copy =
                    new EnumMap<
                            merak.api.GraphEvolutionMode,
                            Map<merak.api.GraphEvolutionSnapshot.Phase, Long>>(
                            merak.api.GraphEvolutionMode.class);
            phases.forEach((mode, counts) -> copy.put(mode, Map.copyOf(counts)));
            phases = Map.copyOf(copy);
            failuresByReason = Map.copyOf(failuresByReason);
        }
    }

    public GraphEvolutionMetrics graphEvolutionSnapshot() {
        var phases =
                new EnumMap<
                        merak.api.GraphEvolutionMode,
                        Map<merak.api.GraphEvolutionSnapshot.Phase, Long>>(
                        merak.api.GraphEvolutionMode.class);
        evolution.forEach(
                (mode, counts) ->
                        phases.put(
                                mode,
                                values(counts, merak.api.GraphEvolutionSnapshot.Phase.class)));
        return new GraphEvolutionMetrics(
                phases, values(evolutionReasons, merak.api.GraphEvolutionException.Reason.class));
    }

    public record Snapshot(
            long submissions,
            long rejected,
            long compileFailures,
            Map<MerakJobResult.Status, Long> terminalCounts,
            long nodesStarted,
            long nodesFailed,
            long compileNanos,
            long queueNanos,
            long executionNanos,
            long callbackFailures,
            long diagnosticDrops,
            ControlSnapshot control,
            StorageSnapshot storage) {
        public Snapshot(
                long submissions,
                long rejected,
                long compileFailures,
                Map<MerakJobResult.Status, Long> terminalCounts,
                long nodesStarted,
                long nodesFailed,
                long compileNanos,
                long queueNanos,
                long executionNanos,
                long callbackFailures,
                long diagnosticDrops) {
            this(
                    submissions,
                    rejected,
                    compileFailures,
                    terminalCounts,
                    nodesStarted,
                    nodesFailed,
                    compileNanos,
                    queueNanos,
                    executionNanos,
                    callbackFailures,
                    diagnosticDrops,
                    new ControlSnapshot(0, 0, Map.of(), Map.of(), 0, 0),
                    new StorageSnapshot(0, 0, 0, 0, 0, 0, Map.of()));
        }

        public Snapshot {
            terminalCounts = Map.copyOf(terminalCounts);
            java.util.Objects.requireNonNull(control);
            java.util.Objects.requireNonNull(storage);
        }
    }
}
