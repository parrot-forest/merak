package merak.internal;

import merak.api.NodeIdentity;
import merak.api.NodeSnapshot;
import merak.api.NodeState;
import merak.graph.ActorAgentGraph;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/** 内部诊断索引；只有协调owner写入。公开查询按需复制，不增加调度热路径的全图复制。 */
public final class NodeSnapshotIndex {
    private volatile Map<String, AtomicReference<NodeSnapshot>> nodes = Map.of();
    private volatile merak.graph.GraphPlan plan;
    private volatile merak.graph.GraphPlan initialPlan;
    private EvolutionJournal evolutionJournal;
    private int evolutionCapacity = 128;

    private record TopologyIndex(long revision, Map<String, RuntimeTopology.NodeVersion> nodes) {}

    private TopologyIndex topology;
    private ScopeHistoryCheckpoint.Origin scopeOrigin;
    private final Map<UUID, merak.api.ScopeTopologySnapshot.Instance> retired =
            new LinkedHashMap<>();
    private final Map<UUID, merak.api.PreparedEvolution> holds = new LinkedHashMap<>();
    private final Map<String, merak.api.ScopeTopologySnapshot.Barrier> barriers =
            new LinkedHashMap<>();
    private final Map<String, NodeSnapshotIndex> scopeIndexes;
    private final EventJournal journal;
    private final AtomicReference<merak.api.RunIdentitySnapshot> identities;
    private final CleanupJournal cleanup;
    private final NodeSnapshotIndex root;
    private final Map<String, AtomicReference<NodeSnapshot>> registry;
    private final String path;
    private final long iteration;
    private final Map<merak.api.AttemptIdentity, merak.api.FanOutSnapshot> fanOuts;
    private final Map<merak.api.AttemptIdentity, merak.api.LoopSnapshot> loops;
    private final Map<UUID, ScopeHistoryCheckpoint.ControlOrigin> controlOrigins;
    private final Map<UUID, merak.api.WaitSnapshot> waits;
    private final int waitHistoryCapacity;

    private record Diagnostic(
            merak.api.AttemptIdentity attempt,
            merak.api.TaskDiagnostic source,
            CancellationDispatcher.Slot finalizer) {}

    private final Map<String, Diagnostic> taskDiagnostics;
    private final TaskEventChannel.Capacity taskEvents;
    private TaskStates taskStates;

    public NodeSnapshotIndex() {
        this(null, null);
    }

    NodeSnapshotIndex(
            EventJournal journal, AtomicReference<merak.api.RunIdentitySnapshot> identities) {
        this(journal, identities, 128);
    }

    NodeSnapshotIndex(
            EventJournal journal,
            AtomicReference<merak.api.RunIdentitySnapshot> identities,
            int cleanupCapacity) {
        this.journal = journal;
        this.identities = identities;
        this.cleanup = new CleanupJournal(cleanupCapacity);
        waitHistoryCapacity = cleanupCapacity;
        taskDiagnostics = new LinkedHashMap<>();
        taskEvents =
                new TaskEventChannel.Capacity(
                        cleanupCapacity,
                        () -> {
                            if (journal != null) journal.publicationDropped();
                        });
        root = this;
        registry = new LinkedHashMap<>();
        path = "/";
        iteration = 0;
        fanOuts = new LinkedHashMap<>();
        loops = new LinkedHashMap<>();
        waits = new LinkedHashMap<>();
        scopeIndexes = new LinkedHashMap<>();
        controlOrigins = new LinkedHashMap<>();
    }

    private NodeSnapshotIndex(NodeSnapshotIndex parent, String path, long iteration) {
        root = parent.root;
        registry = root.registry;
        journal = root.journal;
        identities = root.identities;
        cleanup = root.cleanup;
        fanOuts = root.fanOuts;
        scopeIndexes = root.scopeIndexes;
        this.path = path;
        this.iteration = iteration;
        loops = root.loops;
        controlOrigins = root.controlOrigins;
        waits = root.waits;
        waitHistoryCapacity = root.waitHistoryCapacity;
        taskDiagnostics = root.taskDiagnostics;
        taskEvents = root.taskEvents;
    }

    NodeSnapshotIndex childScope(String path, long iteration) {
        return new NodeSnapshotIndex(this, path, iteration);
    }

    long iteration() {
        return iteration;
    }

    void recordScopeOrigin(ScopeHistoryCheckpoint.Origin origin) {
        synchronized (registry) {
            if (!origin.path().equals(path)
                    || origin.iteration() != iteration
                    || scopeOrigin != null)
                throw new IllegalStateException("Scope origin already assigned or mismatched");
            scopeOrigin = origin;
        }
    }

    Optional<ScopeHistoryCheckpoint.Origin> scopeOrigin() {
        synchronized (registry) {
            return Optional.ofNullable(scopeOrigin);
        }
    }

    void recordControlOrigin(ScopeHistoryCheckpoint.ControlOrigin origin) {
        synchronized (registry) {
            if (!origin.source().node().path().equals(path)
                    || origin.source().node().iteration() != iteration)
                throw CheckpointValues.invalid(
                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
            var previous = controlOrigins.putIfAbsent(origin.source().id(), origin);
            if (previous != null && !previous.equals(origin))
                throw CheckpointValues.invalid(
                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
        }
    }

    Map<UUID, ScopeHistoryCheckpoint.ControlOrigin> controlOrigins() {
        synchronized (registry) {
            return CheckpointValues.ordered(controlOrigins);
        }
    }

    boolean hasChildScopes() {
        synchronized (registry) {
            return root.scopeIndexes.size() > 1;
        }
    }

    java.util.List<ScopeHistoryCheckpoint.Capture> scopeHistory() {
        synchronized (registry) {
            var result = new java.util.ArrayList<ScopeHistoryCheckpoint.Capture>();
            for (var scope : root.scopeIndexes.values()) {
                if (scope.scopeOrigin == null || scope.topology == null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var snapshot = scope.captureTopology();
                var active = new LinkedHashMap<String, TopologyCheckpoint.Active>();
                snapshot.active()
                        .forEach(
                                (id, node) ->
                                        active.put(
                                                id,
                                                new TopologyCheckpoint.Active(
                                                        node.instanceId(),
                                                        node.declarationIndex(),
                                                        node.node().identity().generation())));
                var topology =
                        new TopologyCheckpoint.Image(
                                snapshot.revision(),
                                (long) active.size() + snapshot.retired().size(),
                                active,
                                snapshot.retired());
                result.add(
                        new ScopeHistoryCheckpoint.Capture(
                                scope.scopeOrigin,
                                scope.initialPlan,
                                snapshot.plan(),
                                topology,
                                scope.scopeSnapshots()));
            }
            return java.util.List.copyOf(result);
        }
    }

    void restoreScopeHistory(
            ScopeHistoryCheckpoint.Image image, ScopeDefinitions.Image definitions) {
        synchronized (registry) {
            if (!definitions.current().keySet().equals(image.scopes().keySet())
                    || !definitions.initial().keySet().equals(image.scopes().keySet())
                    || !image.scopes().keySet().containsAll(root.scopeIndexes.keySet()))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
            for (var archived : image.scopes().values()) {
                var origin = archived.origin();
                var graph = definitions.current().get(origin.path());
                var scope = root.scopeIndexes.get(origin.path());
                if (!graph.plan()
                        .definitionHash(origin.handlerVersion())
                        .equals(archived.effectiveHash()))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.GRAPH);
                if (scope == null) {
                    if (!archived.closed())
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    scope = new NodeSnapshotIndex(root, origin.path(), origin.iteration());
                    scope.initialize(image.runId(), graph, 0, false);
                    scope.restoreTopology(
                            RuntimeTopology.restore(graph, archived.topology()),
                            archived.topology().retired(),
                            archived.nodes());
                    scope.initialPlan = definitions.initial().get(origin.path()).plan();
                } else {
                    var actual = scope.captureTopology();
                    var expected = archived.topology();
                    if (actual.iteration() != origin.iteration()
                            || actual.revision() != expected.revision()
                            || !actual.retired().equals(expected.retired())
                            || !actual.active().keySet().equals(expected.active().keySet()))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                    for (var node : actual.active().entrySet()) {
                        var saved = expected.active().get(node.getKey());
                        if (!node.getValue().instanceId().equals(saved.instanceId())
                                || node.getValue().declarationIndex() != saved.declarationIndex())
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.IDENTITY);
                    }
                }
                if (scope.scopeOrigin != null && !scope.scopeOrigin.equals(origin)
                        || !scope.initialPlan
                                .definitionHash(origin.handlerVersion())
                                .equals(archived.initialHash()))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.GRAPH);
                scope.scopeOrigin = origin;
            }
            if (!root.controlOrigins.isEmpty() && !root.controlOrigins.equals(image.controls()))
                throw CheckpointValues.invalid(
                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
            root.controlOrigins.putAll(image.controls());
        }
    }

    void publishFanOut(merak.api.FanOutSnapshot snapshot) {
        synchronized (fanOuts) {
            fanOuts.put(snapshot.parent(), snapshot);
        }
    }

    Map<merak.api.AttemptIdentity, merak.api.FanOutSnapshot> fanOutSnapshots() {
        synchronized (fanOuts) {
            return Collections.unmodifiableMap(new LinkedHashMap<>(fanOuts));
        }
    }

    void publishLoop(merak.api.LoopSnapshot snapshot) {
        synchronized (loops) {
            loops.put(snapshot.parent(), snapshot);
        }
    }

    Map<merak.api.AttemptIdentity, merak.api.LoopSnapshot> loopSnapshots() {
        synchronized (loops) {
            return Collections.unmodifiableMap(new LinkedHashMap<>(loops));
        }
    }

    void publishWait(merak.api.WaitSnapshot snapshot) {
        synchronized (waits) {
            waits.put(snapshot.waitId(), snapshot);
            long terminal =
                    waits.values().stream()
                            .filter(wait -> wait.phase() != merak.api.WaitSnapshot.Phase.WAITING)
                            .count();
            var iterator = waits.values().iterator();
            while (terminal > waitHistoryCapacity && iterator.hasNext())
                if (iterator.next().phase() != merak.api.WaitSnapshot.Phase.WAITING) {
                    iterator.remove();
                    terminal--;
                }
        }
    }

    Map<UUID, merak.api.WaitSnapshot> waitSnapshots() {
        synchronized (waits) {
            return Collections.unmodifiableMap(new LinkedHashMap<>(waits));
        }
    }

    Optional<merak.api.WaitSnapshot> waitSnapshot(UUID id) {
        synchronized (waits) {
            return Optional.ofNullable(waits.get(id));
        }
    }

    merak.api.Values waitCheckpoint() {
        synchronized (waits) {
            return merak.api.Values.copyOf(
                    Map.of(
                            "formatVersion",
                            1,
                            "waits",
                            waits.values().stream().map(CheckpointValues::waitSnapshot).toList()));
        }
    }

    merak.api.Values journalCheckpoint() {
        return journal == null ? merak.api.Values.empty() : journal.checkpoint();
    }

    java.util.List<merak.api.RunEvent> stagedEvents() {
        return journal == null ? java.util.List.of() : journal.stagedEvents();
    }

    void confirmEvents(long sequence) {
        if (journal != null) journal.confirm(sequence);
    }

    void restoreJournal(merak.api.Values checkpoint) {
        if (journal == null) {
            if (checkpoint.size() != 0)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        } else journal.restore(checkpoint);
    }

    void restoreHistory(IndexCheckpoint.Image image) {
        synchronized (registry) {
            for (var entry : registry.entrySet())
                if (!entry.getValue().get().equals(image.nodes().get(entry.getKey())))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
            for (var entry : image.nodes().entrySet())
                if (!registry.containsKey(entry.getKey())) {
                    if (!entry.getValue().state().terminal())
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    registry.put(entry.getKey(), new AtomicReference<>(entry.getValue()));
                }
        }
        image.fanOuts().forEach(this::publishFanOut);
        image.loops().forEach(this::publishLoop);
    }

    void restoreWaits(
            UUID runId,
            long ownerEpoch,
            int maxActive,
            int maxEventBytes,
            merak.api.Values checkpoint) {
        restoreWaits(runId, ownerEpoch, maxActive, maxEventBytes, checkpoint, java.util.Set.of());
    }

    void restoreWaits(
            UUID runId,
            long ownerEpoch,
            int maxActive,
            int maxEventBytes,
            merak.api.Values checkpoint,
            java.util.Set<merak.api.AttemptIdentity> approvals) {
        synchronized (waits) {
            if (!waits.isEmpty())
                throw new IllegalStateException("Wait restore requires a fresh index");
            var restored = new LinkedHashMap<UUID, merak.api.WaitSnapshot>();
            try {
                var data = JsonConfiguration.freeze(checkpoint);
                CheckpointValues.fields(data, "formatVersion", "waits");
                if (CheckpointValues.number(data, "formatVersion") != 1)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.DATA);
                int active = 0, terminal = 0;
                var instances = snapshots();
                var pending = new java.util.HashSet<merak.api.NodeIdentity>();
                for (var raw : CheckpointValues.list(data, "waits")) {
                    var snapshot = CheckpointValues.waitSnapshot(raw);
                    var attempt = snapshot.attempt();
                    var node = attempt.node();
                    if (!node.runId().equals(runId) || attempt.ownerEpoch() >= ownerEpoch)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                    if (snapshot.request().maxEventBytes() > maxEventBytes)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.LIMIT);
                    if (snapshot.phase() == merak.api.WaitSnapshot.Phase.WAITING) {
                        active++;
                        var owned = CheckpointValues.owned(attempt, ownerEpoch);
                        var entry =
                                instances.get(
                                        node.path().equals("/")
                                                ? node.nodeId()
                                                : node.path() + node.nodeId());
                        if (!pending.add(node)
                                || entry == null
                                || !entry.identity().equals(node)
                                || entry.state()
                                        != (approvals.contains(owned)
                                                ? NodeState.CHILD_WAIT
                                                : NodeState.WAITING_EVENT)
                                || !entry.latestAttempt().orElseThrow().identity().equals(owned))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        snapshot =
                                new merak.api.WaitSnapshot(
                                        snapshot.waitId(),
                                        owned,
                                        snapshot.request(),
                                        snapshot.expiresAt(),
                                        snapshot.phase(),
                                        snapshot.acceptedEventId());
                    } else terminal++;
                    if (restored.put(snapshot.waitId(), snapshot) != null)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                }
                long expected =
                        instances.values().stream()
                                        .filter(node -> node.state() == NodeState.WAITING_EVENT)
                                        .count()
                                + approvals.size();
                if (expected != active)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                if (active > maxActive || terminal > waitHistoryCapacity)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.LIMIT);
            } catch (merak.api.InvalidCheckpointException failure) {
                throw failure;
            } catch (IllegalArgumentException
                    | java.time.DateTimeException
                    | NullPointerException
                    | ClassCastException
                    | java.util.NoSuchElementException failure) {
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
            }
            waits.putAll(restored);
        }
    }

    TaskEventChannel eventChannel(
            java.util.function.Consumer<TaskEventChannel.Delivery> receiver,
            CancellationDispatcher cancellations,
            merak.api.AttemptIdentity attempt) {
        return new TaskEventChannel(taskEvents, receiver, cancellations, attempt);
    }

    TaskEventChannel eventChannel(
            java.util.function.Consumer<TaskEventChannel.Delivery> receiver,
            CancellationDispatcher cancellations,
            merak.api.AttemptIdentity attempt,
            java.util.function.Consumer<TaskStates.Request> states) {
        return new TaskEventChannel(
                taskEvents,
                receiver,
                cancellations,
                attempt,
                root.taskStates == null
                        ? merak.api.TaskStateAccess.unavailable()
                        : root.taskStates.open(attempt, states),
                root.taskStates == null
                        ? null
                        : reply -> root.taskStates.completion(reply, attempt.node().runId()));
    }

    TaskEventChannel eventChannel(
            java.util.function.Consumer<TaskEventChannel.Delivery> receiver,
            CancellationDispatcher cancellations,
            merak.api.AttemptIdentity attempt,
            java.util.function.Consumer<TaskStates.Request> states,
            java.util.function.Consumer<EvolutionChannel.Request> evolution) {
        var channel = eventChannel(receiver, cancellations, attempt, states);
        var replies = root.taskStates;
        if (replies != null)
            channel.initializeEvolution(
                    new EvolutionChannel(
                            attempt,
                            taskEvents,
                            evolution,
                            reply -> replies.completion(reply, attempt.node().runId())));
        return channel;
    }

    void configureTaskStates(
            merak.MerakConfigurator configuration,
            BoundedDispatcher publications,
            BoundedDispatcher callbacks,
            merak.metrics.Metrics metrics) {
        if (root.taskStates != null)
            throw new IllegalStateException("Task states already configured");
        root.taskStates =
                new TaskStates(
                        configuration.eventHistoryCapacity(),
                        configuration.maxEventBytes(),
                        publications,
                        callbacks,
                        metrics);
        root.evolutionCapacity = configuration.maxAttemptsPerRun();
    }

    Optional<merak.api.GraphEvolutionSnapshot> publishEvolution(
            merak.api.AttemptIdentity source,
            EvolutionOperations.Entry operation,
            merak.api.GraphEvolutionSnapshot.Phase phase,
            boolean accepted,
            long revision,
            Optional<merak.api.GraphEvolutionException.Reason> reason,
            boolean resultAvailable) {
        synchronized (registry) {
            if (root.evolutionJournal == null)
                root.evolutionJournal =
                        new EvolutionJournal(source.node().runId(), root.evolutionCapacity);
            return root.evolutionJournal.publish(
                    source, operation, phase, accepted, revision, reason, resultAvailable);
        }
    }

    merak.api.GraphEvolutionPage graphEvolutions(merak.api.GraphEvolutionQuery query) {
        synchronized (registry) {
            if (root.evolutionJournal != null) return root.evolutionJournal.page(query);
            if (query.cursor().afterSequence() != 0)
                throw new IllegalArgumentException("Invalid graph evolution cursor");
            return new merak.api.GraphEvolutionPage(java.util.List.of(), query.cursor(), 0, false);
        }
    }

    Optional<EvolutionJournal.Image> evolutionSnapshot() {
        synchronized (registry) {
            return Optional.ofNullable(root.evolutionJournal).map(EvolutionJournal::snapshot);
        }
    }

    void restoreEvolutionJournal(EvolutionJournal restored) {
        synchronized (registry) {
            if (root.evolutionJournal != null)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            root.evolutionJournal = Objects.requireNonNull(restored);
        }
    }

    Map<String, merak.api.TaskStateSnapshot> taskStateSnapshots() {
        return root.taskStates == null ? Map.of() : root.taskStates.snapshots();
    }

    merak.api.TaskStateAccess.Update applyTaskState(TaskStates.Request request) {
        return root.taskStates.apply(request);
    }

    boolean deferTaskSettlement(TaskStates.Request request) {
        return root.taskStates.defer(request);
    }

    void transferTaskSettlements(java.util.UUID id, TerminalTaskStates backend, Throwable failure) {
        if (root.taskStates == null) return;
        var states = root.taskStates;
        states.transfer(
                attempt ->
                        backend == null
                                ? states.memoryTerminal()
                                : backend.open(id, attempt.ownerEpoch()),
                failure);
    }

    merak.api.Values taskStateCheckpoint() {
        return root.taskStates == null ? merak.api.Values.empty() : root.taskStates.checkpoint();
    }

    void restoreTaskStates(merak.api.Values document, merak.MerakConfigurator configuration) {
        if (root.taskStates == null)
            root.taskStates =
                    new TaskStates(
                            configuration.eventHistoryCapacity(),
                            configuration.maxEventBytes(),
                            null,
                            null,
                            null);
        root.taskStates.restore(document);
    }

    void failTaskStates(Throwable failure) {
        if (root.taskStates != null) root.taskStates.close(failure);
    }

    void finalizeTaskStates(
            Map<String, merak.api.TaskStateSnapshot> expected,
            Map<String, merak.api.Values> updates,
            long revision) {
        if (!taskStateSnapshots().equals(expected))
            throw new IllegalStateException("Task finalization state changed");
        updates.forEach(
                (key, data) -> {
                    var updated =
                            root.taskStates.reconcile(key, expected.get(key).revision(), data);
                    if (!updated.applied())
                        throw new IllegalStateException("Task finalization revision changed");
                    if (journal != null)
                        journal.terminalStateReconciled(
                                key, updated.current().revision(), revision);
                });
        if (journal != null && identities != null)
            identities.updateAndGet(
                    old ->
                            new merak.api.RunIdentitySnapshot(
                                    old.runId(),
                                    old.revision(),
                                    Math.max(old.lastSequence(), journal.sequence()),
                                    old.acceptedCompletions(),
                                    old.lastAttempt(),
                                    old.rejections()));
    }

    void closeTaskEvents() {
        failTaskStates(
                new merak.api.TaskStateException(merak.api.TaskStateException.Reason.CLOSED));
        taskEvents.close();
        synchronized (taskDiagnostics) {
            taskDiagnostics.replaceAll(
                    (key, value) -> {
                        if (value.finalizer() != null) value.finalizer().cancel();
                        return new Diagnostic(value.attempt(), value.source(), null);
                    });
        }
    }

    void taskEvent(merak.api.TaskEvent event, merak.api.AttemptIdentity attempt, long revision) {
        if (journal != null) journal.taskEvent(event, Optional.of(attempt), revision);
    }

    void frameworkEvent(merak.api.TaskEvent event, long revision) {
        if (journal != null) journal.taskEvent(event, Optional.empty(), revision);
    }

    void registerDiagnostic(
            String key,
            merak.api.AttemptIdentity attempt,
            merak.api.TaskDiagnostic diagnostic,
            CancellationDispatcher.Slot finalizer) {
        synchronized (taskDiagnostics) {
            var previous = taskDiagnostics.get(key);
            if (previous != null) {
                if (previous.source() != diagnostic)
                    throw new IllegalArgumentException("Diagnostic key already registered");
                if (finalizer != null) finalizer.dismiss();
                return;
            }
            if (taskDiagnostics.size() >= waitHistoryCapacity)
                throw new java.util.concurrent.RejectedExecutionException(
                        "Run diagnostic capacity reached");
            taskDiagnostics.put(key, new Diagnostic(attempt, diagnostic, finalizer));
        }
    }

    merak.api.TaskDiagnostic acquireDiagnostic(
            String key,
            merak.api.AttemptIdentity attempt,
            merak.api.TaskDiagnostic initial,
            CancellationDispatcher.Slot finalizer) {
        synchronized (taskDiagnostics) {
            var previous = taskDiagnostics.get(key);
            if (previous != null) {
                if (!previous.source().namespace().equals(initial.namespace()))
                    throw new IllegalArgumentException("Diagnostic namespace mismatch");
                if (finalizer != null) finalizer.dismiss();
                return previous.source();
            }
            registerDiagnostic(key, attempt, initial, finalizer);
            return initial;
        }
    }

    Map<String, merak.api.Values> taskDiagnostics() {
        var result = new LinkedHashMap<String, merak.api.Values>();
        synchronized (taskDiagnostics) {
            taskDiagnostics.forEach((key, value) -> result.put(key, value.source().snapshot()));
        }
        return Collections.unmodifiableMap(result);
    }

    void publishTerminalDiagnostics(merak.api.RunState state, long revision) {
        if (journal == null) return;
        synchronized (taskDiagnostics) {
            taskDiagnostics.forEach(
                    (key, value) ->
                            journal.taskEvent(
                                    new merak.api.TaskEvent(
                                            value.source().namespace(),
                                            "TERMINATED",
                                            merak.api.Values.copyOf(
                                                    Map.of(
                                                            "key",
                                                            key,
                                                            "status",
                                                            state.name(),
                                                            "snapshot",
                                                            value.source().snapshot().asMap()))),
                                    Optional.of(value.attempt()),
                                    revision));
        }
    }

    void cleanupFailure(
            merak.api.AttemptIdentity attempt,
            merak.api.CleanupDiagnostic.Phase phase,
            Throwable failure,
            boolean terminal) {
        cleanup.record(attempt, phase, failure, terminal);
    }

    merak.api.CleanupSnapshot cleanupDiagnostics() {
        return cleanup.snapshot();
    }

    void initialize(UUID runId, ActorAgentGraph graph) {
        initialize(runId, graph, 0);
    }

    void initialize(UUID runId, ActorAgentGraph graph, long revision) {
        initialize(runId, graph, revision, true);
    }

    void initialize(UUID runId, ActorAgentGraph graph, long revision, boolean publishInitial) {
        if (!nodes.isEmpty()) throw new IllegalStateException("Node snapshots already initialized");
        Map<String, AtomicReference<NodeSnapshot>> initial = new LinkedHashMap<>();
        graph.nodes()
                .forEach(
                        (id, node) ->
                                initial.put(
                                        id,
                                        new AtomicReference<>(
                                                new NodeSnapshot(
                                                        new NodeIdentity(
                                                                runId, path, id, iteration),
                                                        node.dependencies().isEmpty()
                                                                ? NodeState.READY
                                                                : NodeState.PENDING,
                                                        0,
                                                        Optional.empty()))));
        synchronized (registry) {
            for (var id : initial.keySet())
                if (registry.containsKey(key(id)))
                    throw new IllegalStateException("Node instance already registered");
            initial.forEach((id, reference) -> registry.put(key(id), reference));
            scopeIndexes.put(path, this);
        }
        nodes = Collections.unmodifiableMap(initial);
        plan = graph.plan();
        initialPlan = plan;
        if (journal != null) {
            if (root == this) journal.bindReference(graph.graphReference());
            if (publishInitial)
                nodes.values().forEach(node -> journal.nodeState(node.get(), revision));
        }
    }

    void restoreScope(Map<String, NodeSnapshot> restored) {
        if (!nodes.keySet().equals(restored.keySet()))
            throw new merak.api.InvalidCheckpointException(
                    merak.api.InvalidCheckpointException.Reason.STATE);
        restored.forEach(
                (id, snapshot) -> {
                    if (!nodes.get(id).get().identity().equals(snapshot.identity()))
                        throw new merak.api.InvalidCheckpointException(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                });
        restored.forEach((id, snapshot) -> nodes.get(id).set(snapshot));
    }

    private String key(String id) {
        return path.equals("/") ? id : path + id;
    }

    Object topologyLock() {
        return registry;
    }

    void publishHold(merak.api.PreparedEvolution prepared) {
        synchronized (registry) {
            holds.put(prepared.leaseId(), prepared);
        }
    }

    void removeHold(UUID id) {
        synchronized (registry) {
            holds.remove(id);
        }
    }

    void publishBarrier(merak.api.ScopeTopologySnapshot.Barrier barrier) {
        synchronized (registry) {
            barriers.put(barrier.region().name(), barrier);
        }
    }

    void removeBarrier(String name) {
        synchronized (registry) {
            barriers.remove(name);
        }
    }

    void clearHolds() {
        synchronized (registry) {
            holds.clear();
            barriers.clear();
        }
    }

    merak.api.ScopeTopologySnapshot topologySnapshot() {
        synchronized (registry) {
            return captureTopology();
        }
    }

    private merak.api.ScopeTopologySnapshot captureTopology() {
        if (topology == null) return null;
        var active = new LinkedHashMap<String, merak.api.ScopeTopologySnapshot.Instance>();
        topology.nodes()
                .forEach(
                        (id, node) ->
                                active.put(
                                        id,
                                        new merak.api.ScopeTopologySnapshot.Instance(
                                                node.instanceId(),
                                                node.declarationIndex(),
                                                get(id))));
        return new merak.api.ScopeTopologySnapshot(
                path, iteration, topology.revision(), plan, active, retired, holds, barriers);
    }

    void bindTopology(RuntimeTopology topology) {
        synchronized (registry) {
            this.topology = topologyIndex(topology);
        }
    }

    void restoreTopology(
            RuntimeTopology topology,
            Map<UUID, merak.api.ScopeTopologySnapshot.Instance> history,
            Map<String, NodeSnapshot> restored) {
        synchronized (registry) {
            for (var entry : restored.entrySet()) {
                nodes.get(entry.getKey()).set(entry.getValue());
            }
            this.topology = topologyIndex(topology);
            retired.putAll(history);
        }
    }

    private static TopologyIndex topologyIndex(RuntimeTopology topology) {
        return new TopologyIndex(topology.revision(), topology.nodes());
    }

    void reviseTopology(RuntimeTopology.Change change, long revision) {
        synchronized (registry) {
            var next = new LinkedHashMap<String, AtomicReference<NodeSnapshot>>();
            for (String id : change.changed())
                if (nodes.containsKey(id)) {
                    var old = change.before().nodes().get(id);
                    var snapshot = nodes.get(id).get();
                    if (snapshot.state() == NodeState.QUEUED) {
                        snapshot = NodeLifecycle.finish(snapshot, NodeState.CANCELLED);
                        if (journal != null) journal.nodeState(snapshot, revision);
                    }
                    retired.put(
                            old.instanceId(),
                            new merak.api.ScopeTopologySnapshot.Instance(
                                    old.instanceId(), old.declarationIndex(), snapshot));
                    registry.remove(key(id));
                }
            for (var entry : change.after().nodes().entrySet()) {
                String id = entry.getKey();
                var reference = nodes.get(id);
                if (change.changed().contains(id))
                    reference =
                            new AtomicReference<>(
                                    new NodeSnapshot(
                                            new NodeIdentity(
                                                    nodes.values()
                                                            .iterator()
                                                            .next()
                                                            .get()
                                                            .identity()
                                                            .runId(),
                                                    path,
                                                    id,
                                                    iteration,
                                                    entry.getValue().generation()),
                                            NodeState.PENDING,
                                            0,
                                            Optional.empty()));
                next.put(id, reference);
                registry.put(key(id), reference);
            }
            nodes = Collections.unmodifiableMap(next);
            plan = change.after().graph().plan();
            topology = topologyIndex(change.after());
            if (journal != null)
                change.changed().stream()
                        .filter(next::containsKey)
                        .forEach(id -> journal.nodeState(next.get(id).get(), revision));
        }
    }

    public Map<String, merak.api.ScopeTopologySnapshot> topologySnapshots() {
        synchronized (registry) {
            var result = new LinkedHashMap<String, merak.api.ScopeTopologySnapshot>();
            root.scopeIndexes.forEach(
                    (scope, index) -> {
                        if (index.topology == null) return;
                        result.put(scope, index.captureTopology());
                    });
            return Collections.unmodifiableMap(result);
        }
    }

    NodeSnapshot get(String id) {
        return nodes.get(id).get();
    }

    boolean attemptSucceeded(merak.api.AttemptIdentity attempt) {
        synchronized (registry) {
            var index = root.scopeIndexes.get(attempt.node().path());
            if (index == null) return false;
            var current = index.nodes.get(attempt.node().nodeId());
            if (current != null && succeeded(current.get(), attempt)) return true;
            return index.retired.values().stream()
                    .anyMatch(instance -> succeeded(instance.node(), attempt));
        }
    }

    private static boolean succeeded(NodeSnapshot snapshot, merak.api.AttemptIdentity attempt) {
        return snapshot.state() == NodeState.SUCCEEDED
                && snapshot.identity().equals(attempt.node())
                && snapshot.latestAttempt()
                        .filter(
                                latest ->
                                        latest.identity().id().equals(attempt.id())
                                                && latest.identity().number() == attempt.number())
                        .isPresent();
    }

    void publish(NodeSnapshot snapshot, long revision) {
        nodes.get(snapshot.identity().nodeId()).set(snapshot);
        if (journal != null) journal.nodeState(snapshot, revision);
    }

    void terminate(NodeState end, long revision) {
        for (var snapshot : snapshots().values())
            if (!snapshot.state().terminal()) {
                var finished = NodeLifecycle.finish(snapshot, end);
                synchronized (registry) {
                    registry.get(
                                    snapshot.identity().path().equals("/")
                                            ? snapshot.identity().nodeId()
                                            : snapshot.identity().path()
                                                    + snapshot.identity().nodeId())
                            .set(finished);
                }
                if (journal != null) journal.nodeState(finished, revision);
            }
    }

    void runState(merak.api.RunSnapshot state) {
        if (journal == null) return;
        journal.runState(state, identities.get().revision());
        identities.updateAndGet(
                old ->
                        new merak.api.RunIdentitySnapshot(
                                old.runId(),
                                old.revision(),
                                Math.max(old.lastSequence(), journal.sequence()),
                                old.acceptedCompletions(),
                                old.lastAttempt(),
                                old.rejections()));
    }

    void rejected(merak.api.CompletionRejection reason, long revision) {
        if (journal != null) journal.rejected(reason, revision);
    }

    long sequence(long fallback) {
        return journal == null ? fallback : Math.max(fallback, journal.sequence());
    }

    merak.api.EventSnapshot events() {
        return journal.snapshot();
    }

    merak.api.EventSubscription observe(java.util.function.Consumer<merak.api.RunEvent> observer) {
        return journal.observe(observer);
    }

    public Map<String, NodeSnapshot> snapshots() {
        if (root != this) return scopeSnapshots();
        Map<String, NodeSnapshot> copy = new LinkedHashMap<>();
        synchronized (registry) {
            registry.forEach((id, value) -> copy.put(id, value.get()));
        }
        return Collections.unmodifiableMap(copy);
    }

    Map<String, NodeSnapshot> scopeSnapshots() {
        Map<String, NodeSnapshot> copy = new LinkedHashMap<>();
        nodes.forEach((id, value) -> copy.put(id, value.get()));
        return Collections.unmodifiableMap(copy);
    }

    public Optional<merak.graph.GraphPlan> plan() {
        return Optional.ofNullable(initialPlan);
    }

    void initialPlan(merak.graph.GraphPlan original) {
        initialPlan = java.util.Objects.requireNonNull(original);
    }
}
