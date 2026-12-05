package merak.internal;

import merak.api.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 保留已退出子作用域的只读历史，避免恢复后丢失原节点和动态控制诊断。 */
final class IndexCheckpoint {
    record Image(
            Map<String, NodeSnapshot> nodes,
            List<FanOutSnapshot> fanOuts,
            List<LoopSnapshot> loops) {}

    private IndexCheckpoint() {}

    static Values capture(NodeSnapshotIndex index) {
        return Values.copyOf(
                Map.of(
                        "nodes",
                        index.snapshots().values().stream()
                                .map(
                                        value ->
                                                Map.of(
                                                        "identity",
                                                        node(value.identity()),
                                                        "snapshot",
                                                        snapshot(value)))
                                .toList(),
                        "fanOuts",
                        index.fanOutSnapshots().values().stream()
                                .map(IndexCheckpoint::fanOut)
                                .toList(),
                        "loops",
                        index.loopSnapshots().values().stream()
                                .map(IndexCheckpoint::loop)
                                .toList()));
    }

    private static Map<String, Object> fanOut(FanOutSnapshot value) {
        return Map.of(
                "parent",
                attempt(value.parent()),
                "definition",
                value.definition(),
                "expected",
                value.expectedChildren(),
                "sealed",
                value.sealed(),
                "phase",
                value.phase().name(),
                "active",
                value.activeChildren(),
                "completed",
                value.completedChildren(),
                "failed",
                value.failedChildren(),
                "failure",
                value.failure().stream().toList());
    }

    private static Map<String, Object> loop(LoopSnapshot value) {
        return Map.of(
                "parent",
                attempt(value.parent()),
                "definition",
                value.definition(),
                "phase",
                value.phase().name(),
                "started",
                value.startedIterations(),
                "completed",
                value.completedIterations(),
                "retained",
                value.retainedHistory(),
                "dropped",
                value.droppedHistory(),
                "consumed",
                value.consumedIterations(),
                "nodes",
                value.admittedNodes(),
                "failure",
                value.failure().stream().toList());
    }

    static Image decode(
            UUID runId,
            long savedEpoch,
            long maximumRevision,
            long epoch,
            Values data,
            int maximumNodes,
            int maximumControls,
            Map<NodeIdentity, NodeSnapshot> retired) {
        return decode(
                runId,
                savedEpoch,
                maximumRevision,
                epoch,
                data,
                maximumNodes,
                maximumControls,
                retired,
                Set.of());
    }

    static Image decode(
            UUID runId,
            long savedEpoch,
            long maximumRevision,
            long epoch,
            Values data,
            int maximumNodes,
            int maximumControls,
            Map<NodeIdentity, NodeSnapshot> retired,
            Set<AttemptIdentity> stopping) {
        fields(data, "nodes", "fanOuts", "loops");
        var nodes = new LinkedHashMap<String, NodeSnapshot>();
        if (savedEpoch < 0 || savedEpoch >= epoch || maximumRevision < 0)
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        if (list(data, "nodes").size() > maximumNodes
                || list(data, "fanOuts").size() > maximumControls
                || list(data, "loops").size() > maximumControls)
            throw invalid(InvalidCheckpointException.Reason.LIMIT);
        for (var raw : list(data, "nodes")) {
            var row = object(raw);
            fields(row, "identity", "snapshot");
            var id = node(get(row, "identity"));
            var value = snapshot(id, get(row, "snapshot"));
            if (!id.runId().equals(runId)
                    || !value.identity().equals(id)
                    || !ExecutionCoordinator.validNodeState(value))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            var latest =
                    value.latestAttempt()
                            .map(
                                    attempt -> {
                                        if (attempt.identity().ownerEpoch() > savedEpoch
                                                || !value.state().terminal()
                                                        && !stopping.contains(attempt.identity())
                                                        && attempt.identity().ownerEpoch()
                                                                != savedEpoch
                                                || attempt.identity().createdRevision()
                                                        > maximumRevision)
                                            throw invalid(
                                                    InvalidCheckpointException.Reason.IDENTITY);
                                        return value.state().terminal()
                                                        || stopping.contains(attempt.identity())
                                                ? attempt
                                                : new AttemptSnapshot(
                                                        owned(attempt.identity(), epoch),
                                                        attempt.state());
                                    });
            if (nodes.put(
                            key(id),
                            new NodeSnapshot(id, value.state(), value.attemptsStarted(), latest))
                    != null) throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        var fanOuts = new ArrayList<FanOutSnapshot>();
        var parents = new HashSet<UUID>();
        for (var raw : list(data, "fanOuts")) {
            var row = object(raw);
            fields(
                    row,
                    "parent",
                    "definition",
                    "expected",
                    "sealed",
                    "phase",
                    "active",
                    "completed",
                    "failed",
                    "failure");
            var phase = FanOutSnapshot.Phase.valueOf(text(row, "phase"));
            var parent =
                    parent(
                            runId,
                            savedEpoch,
                            maximumRevision,
                            epoch,
                            get(row, "parent"),
                            phase == FanOutSnapshot.Phase.RUNNING,
                            nodes,
                            retired);
            if (!parents.add(parent.id()))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            fanOuts.add(
                    new FanOutSnapshot(
                            parent,
                            text(row, "definition"),
                            count(row, "expected"),
                            flag(row, "sealed"),
                            phase,
                            count(row, "active"),
                            count(row, "completed"),
                            count(row, "failed"),
                            failure(row)));
        }
        var loops = new ArrayList<LoopSnapshot>();
        for (var raw : list(data, "loops")) {
            var row = object(raw);
            fields(
                    row,
                    "parent",
                    "definition",
                    "phase",
                    "started",
                    "completed",
                    "retained",
                    "dropped",
                    "consumed",
                    "nodes",
                    "failure");
            var phase = LoopSnapshot.Phase.valueOf(text(row, "phase"));
            var parent =
                    parent(
                            runId,
                            savedEpoch,
                            maximumRevision,
                            epoch,
                            get(row, "parent"),
                            phase == LoopSnapshot.Phase.RUNNING,
                            nodes,
                            retired);
            if (!parents.add(parent.id()))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            loops.add(
                    new LoopSnapshot(
                            parent,
                            text(row, "definition"),
                            phase,
                            count(row, "started"),
                            count(row, "completed"),
                            count(row, "retained"),
                            count(row, "dropped"),
                            count(row, "consumed"),
                            number(row, "nodes"),
                            failure(row)));
        }
        return new Image(ordered(nodes), List.copyOf(fanOuts), List.copyOf(loops));
    }

    private static AttemptIdentity parent(
            UUID runId,
            long savedEpoch,
            long maximumRevision,
            long epoch,
            Object raw,
            boolean active,
            Map<String, NodeSnapshot> nodes,
            Map<NodeIdentity, NodeSnapshot> retired) {
        var previous = attempt(raw);
        var parent = active ? owned(previous, epoch) : previous;
        var node = nodes.get(key(parent.node()));
        if (node == null || !node.identity().equals(parent.node()))
            node = retired.get(parent.node());
        if (!parent.node().runId().equals(runId)
                || previous.ownerEpoch() > savedEpoch
                || previous.createdRevision() > maximumRevision
                || active && previous.ownerEpoch() != savedEpoch
                || node == null
                || !node.identity().equals(parent.node())
                || parent.number() > node.attemptsStarted()
                || parent.number() == node.attemptsStarted()
                        && !owned(
                                        parent,
                                        node.latestAttempt().orElseThrow().identity().ownerEpoch())
                                .equals(node.latestAttempt().orElseThrow().identity())
                || active
                        && (node.state() != NodeState.CHILD_WAIT
                                || !node.latestAttempt().orElseThrow().identity().equals(parent)))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        return parent;
    }

    private static Optional<String> failure(Values row) {
        var values = list(row, "failure");
        if (values.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
        return values.isEmpty() ? Optional.empty() : Optional.of((String) values.get(0));
    }

    static String key(NodeIdentity id) {
        return id.path().equals("/") ? id.nodeId() : id.path() + id.nodeId();
    }
}
