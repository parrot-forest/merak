package merak.api;

import java.util.UUID;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;

/** Handle for cooperative cancellation and waiting; completion stages cannot mutate engine state. */
public final class JobHandle {
    private final UUID id;
    private final CompletableFuture<MerakJobResult> future;
    private final BooleanSupplier cancel;
    private final java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>>
            identitySnapshot;
    private final java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot;
    private final java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots;
    private final java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews;
    private final java.util.function.Supplier<EventSnapshot> events;
    private final java.util.function.Function<
                    java.util.function.Consumer<RunEvent>, EventSubscription>
            observe;
    private final java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan;
    private final java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
            graphReference;
    private final java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics;
    private final java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
            fanOutSnapshots;
    private final java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>>
            loopSnapshots;
    private final java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots;
    private final java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal;
    private final java.util.function.Supplier<java.util.Map<String, Values>> taskDiagnostics;
    private final java.util.function.Supplier<java.util.Map<String, TaskStateSnapshot>>
            taskStateSnapshots;
    private final java.util.function.Supplier<java.util.Map<String, ScopeTopologySnapshot>>
            topologySnapshots;
    private final java.util.function.Supplier<java.util.Optional<GraphEvolutionUsage>>
            graphEvolutionUsage;
    private final java.util.function.Function<GraphEvolutionQuery, GraphEvolutionPage>
            graphEvolutions;

    public JobHandle(UUID id, CompletableFuture<MerakJobResult> future, BooleanSupplier cancel) {
        this(id, future, cancel, java.util.Optional::empty);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot) {
        this(id, future, cancel, identitySnapshot, java.util.Optional::empty);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot) {
        this(id, future, cancel, identitySnapshot, snapshot, java.util.Map::of);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                () -> future.minimalCompletionStage());
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                () -> EventSnapshot.empty(id),
                observer -> {
                    throw new UnsupportedOperationException("Manual handle has no event journal");
                });
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                java.util.Optional::empty);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                () -> plan.get().flatMap(merak.graph.GraphPlan::graphReference));
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                CleanupSnapshot::empty);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                java.util.Map::of);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                java.util.Map::of);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>>
                    loopSnapshots) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                loopSnapshots,
                java.util.Map::of,
                event -> {
                    throw new UnsupportedOperationException("Manual handle has no event runtime");
                });
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>> loopSnapshots,
            java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots,
            java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                loopSnapshots,
                waitSnapshots,
                signal,
                java.util.Map::of);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>> loopSnapshots,
            java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots,
            java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal,
            java.util.function.Supplier<java.util.Map<String, Values>> taskDiagnostics) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                loopSnapshots,
                waitSnapshots,
                signal,
                taskDiagnostics,
                java.util.Map::of);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>> loopSnapshots,
            java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots,
            java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal,
            java.util.function.Supplier<java.util.Map<String, Values>> taskDiagnostics,
            java.util.function.Supplier<java.util.Map<String, TaskStateSnapshot>>
                    taskStateSnapshots) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                loopSnapshots,
                waitSnapshots,
                signal,
                taskDiagnostics,
                taskStateSnapshots,
                java.util.Map::of);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>> loopSnapshots,
            java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots,
            java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal,
            java.util.function.Supplier<java.util.Map<String, Values>> taskDiagnostics,
            java.util.function.Supplier<java.util.Map<String, TaskStateSnapshot>>
                    taskStateSnapshots,
            java.util.function.Supplier<java.util.Map<String, ScopeTopologySnapshot>>
                    topologySnapshots) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                loopSnapshots,
                waitSnapshots,
                signal,
                taskDiagnostics,
                taskStateSnapshots,
                topologySnapshots,
                java.util.Optional::empty);
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>> loopSnapshots,
            java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots,
            java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal,
            java.util.function.Supplier<java.util.Map<String, Values>> taskDiagnostics,
            java.util.function.Supplier<java.util.Map<String, TaskStateSnapshot>>
                    taskStateSnapshots,
            java.util.function.Supplier<java.util.Map<String, ScopeTopologySnapshot>>
                    topologySnapshots,
            java.util.function.Supplier<java.util.Optional<GraphEvolutionUsage>>
                    graphEvolutionUsage) {
        this(
                id,
                future,
                cancel,
                identitySnapshot,
                snapshot,
                nodeSnapshots,
                completionViews,
                events,
                observe,
                plan,
                graphReference,
                cleanupDiagnostics,
                fanOutSnapshots,
                loopSnapshots,
                waitSnapshots,
                signal,
                taskDiagnostics,
                taskStateSnapshots,
                topologySnapshots,
                graphEvolutionUsage,
                query -> {
                    if (query.cursor().afterSequence() != 0)
                        throw new IllegalArgumentException("Invalid graph evolution cursor");
                    return new GraphEvolutionPage(java.util.List.of(), query.cursor(), 0, false);
                });
    }

    public JobHandle(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            BooleanSupplier cancel,
            java.util.function.Supplier<java.util.Optional<RunIdentitySnapshot>> identitySnapshot,
            java.util.function.Supplier<java.util.Optional<RunSnapshot>> snapshot,
            java.util.function.Supplier<java.util.Map<String, NodeSnapshot>> nodeSnapshots,
            java.util.function.Supplier<CompletionStage<MerakJobResult>> completionViews,
            java.util.function.Supplier<EventSnapshot> events,
            java.util.function.Function<java.util.function.Consumer<RunEvent>, EventSubscription>
                    observe,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphPlan>> plan,
            java.util.function.Supplier<java.util.Optional<merak.graph.GraphReference>>
                    graphReference,
            java.util.function.Supplier<CleanupSnapshot> cleanupDiagnostics,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, FanOutSnapshot>>
                    fanOutSnapshots,
            java.util.function.Supplier<java.util.Map<AttemptIdentity, LoopSnapshot>> loopSnapshots,
            java.util.function.Supplier<java.util.Map<UUID, WaitSnapshot>> waitSnapshots,
            java.util.function.Function<WaitEvent, CompletionStage<EventReceipt>> signal,
            java.util.function.Supplier<java.util.Map<String, Values>> taskDiagnostics,
            java.util.function.Supplier<java.util.Map<String, TaskStateSnapshot>>
                    taskStateSnapshots,
            java.util.function.Supplier<java.util.Map<String, ScopeTopologySnapshot>>
                    topologySnapshots,
            java.util.function.Supplier<java.util.Optional<GraphEvolutionUsage>>
                    graphEvolutionUsage,
            java.util.function.Function<GraphEvolutionQuery, GraphEvolutionPage> graphEvolutions) {
        this.id = Objects.requireNonNull(id, "id");
        this.future = Objects.requireNonNull(future, "future");
        this.cancel = Objects.requireNonNull(cancel, "cancel");
        this.identitySnapshot = Objects.requireNonNull(identitySnapshot, "identitySnapshot");
        this.snapshot = Objects.requireNonNull(snapshot, "snapshot");
        this.nodeSnapshots = Objects.requireNonNull(nodeSnapshots, "nodeSnapshots");
        this.completionViews = Objects.requireNonNull(completionViews, "completionViews");
        this.events = Objects.requireNonNull(events, "events");
        this.observe = Objects.requireNonNull(observe, "observe");
        this.plan = Objects.requireNonNull(plan, "plan");
        this.graphReference = Objects.requireNonNull(graphReference, "graphReference");
        this.cleanupDiagnostics = Objects.requireNonNull(cleanupDiagnostics, "cleanupDiagnostics");
        this.fanOutSnapshots = Objects.requireNonNull(fanOutSnapshots, "fanOutSnapshots");
        this.loopSnapshots = Objects.requireNonNull(loopSnapshots, "loopSnapshots");
        this.waitSnapshots = Objects.requireNonNull(waitSnapshots, "waitSnapshots");
        this.signal = Objects.requireNonNull(signal, "signal");
        this.taskDiagnostics = Objects.requireNonNull(taskDiagnostics, "taskDiagnostics");
        this.taskStateSnapshots = Objects.requireNonNull(taskStateSnapshots, "taskStateSnapshots");
        this.topologySnapshots = Objects.requireNonNull(topologySnapshots, "topologySnapshots");
        this.graphEvolutionUsage =
                Objects.requireNonNull(graphEvolutionUsage, "graphEvolutionUsage");
        this.graphEvolutions = Objects.requireNonNull(graphEvolutions, "graphEvolutions");
    }

    public UUID id() {
        return id;
    }

    public CompletionStage<MerakJobResult> completion() {
        return Objects.requireNonNull(completionViews.get(), "completion view");
    }

    /** Controls this handle's owner instance; a suspended handle cannot cancel a resumed owner. */
    public boolean cancel() {
        return cancel.getAsBoolean();
    }

    public java.util.Optional<merak.graph.GraphPlan> plan() {
        return Objects.requireNonNull(plan.get(), "graph plan");
    }

    public java.util.Optional<merak.graph.GraphReference> graphReference() {
        return Objects.requireNonNull(graphReference.get(), "graph reference");
    }

    public EventSnapshot events() {
        return Objects.requireNonNull(events.get(), "event snapshot");
    }

    public CleanupSnapshot cleanupDiagnostics() {
        return Objects.requireNonNull(cleanupDiagnostics.get(), "cleanup diagnostics");
    }

    /** 只读最新诊断，可能含终态之后的迟到计量；不改写结果或已封闭事件历史。 */
    public java.util.Map<String, Values> taskDiagnostics() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(taskDiagnostics.get()));
    }

    /** Explicit owner data; durable handles expose only the last committed frame. */
    public java.util.Map<String, TaskStateSnapshot> taskStateSnapshots() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(taskStateSnapshots.get()));
    }

    /** Active topology revisions and retired instances, keyed by scope path. */
    public java.util.Map<String, ScopeTopologySnapshot> topologySnapshots() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(topologySnapshots.get()));
    }

    /** 最新内存演进计量；未使用演进或未提供此视图的句柄返回empty，不包含图正文。 */
    public java.util.Optional<GraphEvolutionUsage> graphEvolutionUsage() {
        return Objects.requireNonNull(graphEvolutionUsage.get(), "graph evolution usage");
    }

    /** 初始编译计划由plan()提供，当前有效结构按明确scope查询。 */
    public java.util.Optional<merak.graph.GraphPlan> effectivePlan(String scope) {
        validateScope(scope);
        var topology = topologySnapshots.get().get(scope);
        return topology == null
                ? scope.equals("/") ? plan() : java.util.Optional.empty()
                : java.util.Optional.of(topology.plan());
    }

    public java.util.Optional<ScopeTopologySnapshot> topologySnapshot(
            String scope, long afterRevision) {
        validateScope(scope);
        if (afterRevision < -1) throw new IllegalArgumentException("Invalid topology cursor");
        return java.util.Optional.ofNullable(topologySnapshots.get().get(scope))
                .filter(topology -> topology.revision() > afterRevision);
    }

    private static void validateScope(String scope) {
        if (scope == null || !scope.startsWith("/") || !scope.endsWith("/"))
            throw new IllegalArgumentException("Expected a complete runtime scope path");
    }

    public GraphEvolutionPage graphEvolutions(int limit, int maxBytes) {
        return graphEvolutions(GraphEvolutionCursor.beginning(id), limit, maxBytes);
    }

    public GraphEvolutionPage graphEvolutions(
            GraphEvolutionCursor cursor, int limit, int maxBytes) {
        var query = new GraphEvolutionQuery(cursor, limit, maxBytes);
        if (!id.equals(cursor.runId()))
            throw new IllegalArgumentException("Graph evolution cursor belongs to another run");
        return Objects.requireNonNull(graphEvolutions.apply(query), "graph evolution page");
    }

    public java.util.Map<AttemptIdentity, FanOutSnapshot> fanOutSnapshots() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(fanOutSnapshots.get()));
    }

    public java.util.Map<AttemptIdentity, LoopSnapshot> loopSnapshots() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(loopSnapshots.get()));
    }

    public java.util.Map<UUID, WaitSnapshot> waitSnapshots() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(waitSnapshots.get()));
    }

    /** schema校验在调用方执行；持久提交的ACCEPTED等待存储确认，普通提交保留内存语义。 */
    public CompletionStage<EventReceipt> signal(WaitEvent event) {
        return Objects.requireNonNull(
                signal.apply(Objects.requireNonNull(event, "event")), "event receipt");
    }

    public EventSubscription observe(java.util.function.Consumer<RunEvent> observer) {
        return Objects.requireNonNull(
                observe.apply(Objects.requireNonNull(observer, "observer")), "subscription");
    }

    public java.util.Optional<RunIdentitySnapshot> identitySnapshot() {
        return Objects.requireNonNull(identitySnapshot.get(), "identity snapshot");
    }

    public java.util.Optional<RunSnapshot> snapshot() {
        return Objects.requireNonNull(snapshot.get(), "run snapshot");
    }

    public java.util.Map<String, NodeSnapshot> nodeSnapshots() {
        return java.util.Collections.unmodifiableMap(
                new java.util.LinkedHashMap<>(nodeSnapshots.get()));
    }

    public MerakJobResult await() throws InterruptedException {
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("Engine completion failed", e.getCause());
        }
    }
}
