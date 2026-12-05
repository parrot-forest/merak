package merak.internal;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;

/** 内部每运行登记；seal阻止迟到编译/物化，close只在Actor真正停止后回收已有额度。 */
public final class RunResources implements AutoCloseable {
    private final UUID id;
    private final RuntimeResourceBudget budget;
    private final Set<RuntimeResourceBudget.Lease> leases = new HashSet<>();

    private record LoopKey(merak.api.NodeIdentity node, String definition) {}

    record LoopAdmission(int iterations, long nodes) {}

    private final java.util.Map<LoopKey, LoopAdmission> loopAdmissions = new java.util.HashMap<>();
    private int nodes, reservedNodes, attemptRecords, recoveryRecords, eventWaits;
    private boolean sealed, closed, restored, restorePending;
    private int unclaimedRestoredWaits;
    private int unclaimedRestoredNodes;
    private Object reservationEpoch = new Object();
    private EvolutionBudget evolution;
    private int closedNodes, closedAttempts;
    private final java.util.concurrent.atomic.AtomicReference<merak.api.GraphEvolutionUsage>
            evolutionView = new java.util.concurrent.atomic.AtomicReference<>();

    RunResources(UUID id, RuntimeResourceBudget budget) {
        this.id = id;
        this.budget = budget;
    }

    UUID id() {
        return id;
    }

    boolean ownedBy(RuntimeResourceBudget owner) {
        return budget == owner;
    }

    synchronized boolean isSealed() {
        return sealed;
    }

    synchronized EvolutionBudget evolutionBudget() {
        if (evolution == null) evolution = new EvolutionBudget();
        return evolution;
    }

    synchronized void publishEvolutionUsage() {
        if (!restorePending && evolution != null && evolution.used())
            evolutionView.set(
                    evolution.snapshot(
                            id,
                            closed ? closedNodes : nodes,
                            closed ? closedAttempts : attemptRecords,
                            reservedNodes,
                            sealed));
    }

    java.util.function.Supplier<java.util.Optional<merak.api.GraphEvolutionUsage>>
            evolutionUsageView() {
        var view = evolutionView;
        return () -> java.util.Optional.ofNullable(view.get());
    }

    synchronized void admitNodes(int count) {
        if (count < 0) throw new IllegalArgumentException("Negative node count");
        if (sealed) throw new CancellationException("Run resource registration sealed");
        if (count > nodes) {
            budget.resizeNodes(nodes + reservedNodes, (long) count + reservedNodes);
            nodes = count;
            publishEvolutionUsage();
        }
    }

    synchronized void admitExpansionNodes(int additional) {
        if (additional < 0) throw new IllegalArgumentException("Negative expansion node count");
        if (sealed) throw new CancellationException("Run resource registration sealed");
        long total = (long) nodes + additional;
        budget.resizeNodes(nodes + reservedNodes, total + reservedNodes);
        nodes = (int) total;
        publishEvolutionUsage();
    }

    synchronized ExpansionReservation reserveExpansionNodes(int additional) {
        if (additional < 0) throw new IllegalArgumentException("Negative expansion reservation");
        if (sealed) throw new CancellationException("Run resource registration sealed");
        budget.resizeNodes(nodes + reservedNodes, (long) nodes + reservedNodes + additional);
        reservedNodes = Math.addExact(reservedNodes, additional);
        publishEvolutionUsage();
        return new ExpansionReservation(additional);
    }

    synchronized ExpansionReservation claimRestoredExpansionNodes(int count) {
        if (!restorePending || closed || sealed || count < 0 || count > unclaimedRestoredNodes)
            throw new IllegalStateException("No matching restored node reservation");
        unclaimedRestoredNodes -= count;
        return new ExpansionReservation(count);
    }

    final class ExpansionReservation implements AutoCloseable {
        private final int count;
        private final Object epoch = reservationEpoch;
        private boolean settled;

        private ExpansionReservation(int count) {
            this.count = count;
        }

        int count() {
            return count;
        }

        void commit() {
            synchronized (RunResources.this) {
                if (settled || sealed || epoch != reservationEpoch)
                    throw new CancellationException("Expansion reservation is no longer open");
                if (restorePending)
                    throw new IllegalStateException("Restored resources have not been admitted");
                reservedNodes -= count;
                nodes = Math.addExact(nodes, count);
                settled = true;
                publishEvolutionUsage();
            }
        }

        @Override
        public void close() {
            synchronized (RunResources.this) {
                if (settled) return;
                settled = true;
                if (!closed && epoch == reservationEpoch) {
                    if (!restorePending)
                        budget.resizeNodes(
                                nodes + reservedNodes, (long) nodes + reservedNodes - count);
                    reservedNodes -= count;
                    publishEvolutionUsage();
                }
            }
        }
    }

    synchronized RuntimeResourceBudget.Lease acquire(Runnable signal) {
        if (sealed) return null;
        var lease = budget.acquire(id, signal, this::detach);
        if (lease != null) leases.add(lease);
        return lease;
    }

    synchronized LoopAdmission admitLoopIteration(
            merak.api.NodeIdentity node,
            String definition,
            merak.graph.LoopLimits limits,
            int count) {
        if (!id.equals(node.runId()) || count < 1)
            throw new IllegalArgumentException("Invalid loop resource owner or node count");
        if (sealed) throw new CancellationException("Run resource registration sealed");
        var key = new LoopKey(node, definition);
        var previous = loopAdmissions.getOrDefault(key, new LoopAdmission(0, 0));
        long iterations = (long) previous.iterations() + 1, nodes = previous.nodes() + count;
        if (iterations > limits.maxIterations() || nodes > limits.maxNodes())
            throw new merak.api.LoopLimitExceededException(
                    "Cumulative loop iteration or node limit exceeded");
        admitExpansionNodes(count);
        var admitted = new LoopAdmission((int) iterations, nodes);
        loopAdmissions.put(key, admitted);
        return admitted;
    }

    synchronized LoopAdmission loopAdmission(merak.api.NodeIdentity node, String definition) {
        if (!id.equals(node.runId()))
            throw new IllegalArgumentException("Invalid loop resource owner");
        if (sealed) throw new CancellationException("Run resource registration sealed");
        return loopAdmissions.getOrDefault(new LoopKey(node, definition), new LoopAdmission(0, 0));
    }

    synchronized void admitAttempt() {
        if (sealed) throw new CancellationException("Run resource registration sealed");
        long next = (long) attemptRecords + 1;
        budget.resizeAttemptRecords(attemptRecords, next);
        attemptRecords = (int) next;
        publishEvolutionUsage();
    }

    synchronized void resizeRecoveryRecords(int count) {
        if (count < 0) throw new IllegalArgumentException("Negative recovery record count");
        if (sealed) throw new CancellationException("Run resource registration sealed");
        if (restorePending)
            throw new IllegalStateException("Restored resources have not been admitted");
        budget.resizeRecoveryRecords(recoveryRecords, count);
        recoveryRecords = count;
    }

    synchronized void restoreRecoveryRecords(int count, boolean legacy) {
        if (!restorePending || count < 0)
            throw new IllegalStateException("No pending restored resources");
        if (!legacy && recoveryRecords != count)
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        recoveryRecords = count;
    }

    synchronized int recoveryRecords() {
        return recoveryRecords;
    }

    synchronized Runnable acquireEventWait() {
        if (sealed) throw new CancellationException("Run resource registration sealed");
        budget.resizeEventWaits(eventWaits, (long) eventWaits + 1);
        eventWaits++;
        return eventWaitRelease();
    }

    synchronized Runnable claimRestoredEventWait() {
        if (sealed) throw new CancellationException("Run resource registration sealed");
        if (unclaimedRestoredWaits == 0)
            throw new IllegalStateException("No unclaimed restored event wait");
        unclaimedRestoredWaits--;
        return eventWaitRelease();
    }

    private Runnable eventWaitRelease() {
        var released = new java.util.concurrent.atomic.AtomicBoolean();
        return () -> {
            synchronized (RunResources.this) {
                if (released.compareAndSet(false, true) && !closed) {
                    budget.resizeEventWaits(eventWaits, eventWaits - 1L);
                    eventWaits--;
                }
            }
        };
    }

    synchronized merak.api.Values checkpoint() {
        return JsonConfiguration.freeze(checkpointData());
    }

    synchronized merak.api.Values checkpointData() {
        if (closed) throw new IllegalStateException("Run resources already closed");
        if (restorePending)
            throw new IllegalStateException("Restored resources have not been admitted");
        var loops = new java.util.ArrayList<Object>();
        loopAdmissions.forEach(
                (key, value) ->
                        loops.add(
                                java.util.Map.of(
                                        "node",
                                        CheckpointValues.node(key.node()),
                                        "definition",
                                        key.definition(),
                                        "iterations",
                                        value.iterations(),
                                        "nodes",
                                        value.nodes())));
        var data =
                new java.util.LinkedHashMap<String, Object>(
                        java.util.Map.of(
                                "formatVersion",
                                1,
                                "runId",
                                id.toString(),
                                "nodes",
                                nodes,
                                "attemptRecords",
                                attemptRecords,
                                "eventWaits",
                                eventWaits,
                                "sealed",
                                sealed,
                                "loops",
                                loops));
        if (evolution != null && evolution.used()) {
            data.put("formatVersion", 2);
            data.put("evolution", evolution.checkpoint().asMap());
        }
        if (recoveryRecords != 0) {
            data.put("formatVersion", 3);
            data.put("recoveryRecords", recoveryRecords);
        }
        if (reservedNodes != 0) {
            data.put("formatVersion", 4);
            data.put("reservedNodes", reservedNodes);
            data.put("recoveryRecords", recoveryRecords);
        }
        return merak.api.Values.copyOf(data);
    }

    synchronized void restore(merak.api.Values checkpoint) {
        restoreDeferred(checkpoint);
        admitRestored();
    }

    synchronized void restoreDeferred(merak.api.Values checkpoint) {
        if (sealed
                || closed
                || restored
                || nodes != 0
                || reservedNodes != 0
                || attemptRecords != 0
                || recoveryRecords != 0
                || eventWaits != 0
                || !leases.isEmpty()
                || !loopAdmissions.isEmpty()
                || evolution != null && evolution.used())
            throw new IllegalStateException("Resource restore requires a fresh run");
        int restoredNodes,
                restoredAttempts,
                restoredWaits,
                restoredRecovery = 0,
                restoredReservations = 0;
        var admissions = new java.util.HashMap<LoopKey, LoopAdmission>();
        EvolutionBudget restoredEvolution = null;
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            long format = CheckpointValues.number(data, "formatVersion");
            if (format == 4) {
                restoredReservations = CheckpointValues.count(data, "reservedNodes");
                restoredRecovery = CheckpointValues.count(data, "recoveryRecords");
                if (restoredReservations == 0)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var normalized = new java.util.LinkedHashMap<>(data.asMap());
                normalized.remove("reservedNodes");
                if (restoredRecovery == 0) normalized.remove("recoveryRecords");
                format = restoredRecovery != 0 ? 3 : data.get("evolution").isPresent() ? 2 : 1;
                normalized.put("formatVersion", format);
                data = merak.api.Values.copyOf(normalized);
            }
            if (format == 3) {
                restoredRecovery = CheckpointValues.count(data, "recoveryRecords");
                if (restoredRecovery == 0)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var normalized = new java.util.LinkedHashMap<>(data.asMap());
                normalized.remove("recoveryRecords");
                format = data.get("evolution").isPresent() ? 2 : 1;
                normalized.put("formatVersion", format);
                data = merak.api.Values.copyOf(normalized);
            }
            if (format == 1)
                CheckpointValues.fields(
                        data,
                        "formatVersion",
                        "runId",
                        "nodes",
                        "attemptRecords",
                        "eventWaits",
                        "sealed",
                        "loops");
            else if (format == 2) {
                CheckpointValues.fields(
                        data,
                        "formatVersion",
                        "runId",
                        "nodes",
                        "attemptRecords",
                        "eventWaits",
                        "sealed",
                        "loops",
                        "evolution");
                restoredEvolution =
                        EvolutionBudget.restore(
                                CheckpointValues.object(CheckpointValues.get(data, "evolution")));
                if (!restoredEvolution.used())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
            } else throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
            if (!id.toString().equals(CheckpointValues.text(data, "runId"))
                    || CheckpointValues.flag(data, "sealed"))
                throw CheckpointValues.invalid(
                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
            restoredNodes = CheckpointValues.count(data, "nodes");
            restoredAttempts = CheckpointValues.count(data, "attemptRecords");
            restoredWaits = CheckpointValues.count(data, "eventWaits");
            long loopNodes = 0;
            Math.addExact(restoredNodes, restoredReservations);
            for (var raw : CheckpointValues.list(data, "loops")) {
                var item = CheckpointValues.object(raw);
                CheckpointValues.fields(item, "node", "definition", "iterations", "nodes");
                var node = CheckpointValues.node(CheckpointValues.get(item, "node"));
                String name = CheckpointValues.text(item, "definition");
                int iterations = CheckpointValues.count(item, "iterations");
                long count = CheckpointValues.number(item, "nodes");
                if (!node.runId().equals(id)
                        || !name.matches("[A-Za-z0-9_.-]{1,256}")
                        || iterations < 1
                        || count < iterations
                        || admissions.put(
                                        new LoopKey(node, name),
                                        new LoopAdmission(iterations, count))
                                != null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                loopNodes = Math.addExact(loopNodes, count);
            }
            if (loopNodes > restoredNodes)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        } catch (merak.api.InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException | ArithmeticException | NullPointerException failure) {
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
        }
        nodes = restoredNodes;
        reservedNodes = restoredReservations;
        unclaimedRestoredNodes = restoredReservations;
        attemptRecords = restoredAttempts;
        recoveryRecords = restoredRecovery;
        eventWaits = restoredWaits;
        unclaimedRestoredWaits = restoredWaits;
        loopAdmissions.putAll(admissions);
        evolution = restoredEvolution;
        restored = true;
        restorePending = true;
    }

    synchronized void admitRestored() {
        if (!restorePending || closed || sealed)
            throw new IllegalStateException("No pending restored resources");
        if (unclaimedRestoredNodes != 0)
            throw new IllegalStateException("Restored node reservations have not been attached");
        boolean admittedNodes = false, admittedAttempts = false, admittedRecovery = false;
        try {
            budget.resizeNodes(0, nodes + reservedNodes);
            admittedNodes = true;
            budget.resizeAttemptRecords(0, attemptRecords);
            admittedAttempts = true;
            budget.resizeRecoveryRecords(0, recoveryRecords);
            admittedRecovery = true;
            budget.resizeEventWaits(0, eventWaits);
        } catch (RuntimeException | Error failure) {
            if (admittedRecovery) budget.resizeRecoveryRecords(recoveryRecords, 0);
            if (admittedAttempts) budget.resizeAttemptRecords(attemptRecords, 0);
            if (admittedNodes) budget.resizeNodes(nodes + reservedNodes, 0);
            reservationEpoch = new Object();
            nodes = 0;
            reservedNodes = 0;
            unclaimedRestoredNodes = 0;
            attemptRecords = 0;
            recoveryRecords = 0;
            eventWaits = 0;
            unclaimedRestoredWaits = 0;
            loopAdmissions.clear();
            evolution = null;
            restored = false;
            restorePending = false;
            throw failure;
        }
        restorePending = false;
        publishEvolutionUsage();
    }

    private synchronized void detach(RuntimeResourceBudget.Lease lease) {
        leases.remove(lease);
    }

    synchronized void stopWaiting() {
        budget.cancelWaiting(id);
    }

    synchronized void seal() {
        sealed = true;
        stopWaiting();
        publishEvolutionUsage();
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        reservationEpoch = new Object();
        if (restorePending) {
            nodes = 0;
            reservedNodes = 0;
            unclaimedRestoredNodes = 0;
            attemptRecords = 0;
            recoveryRecords = 0;
            eventWaits = 0;
            unclaimedRestoredWaits = 0;
            loopAdmissions.clear();
            evolution = null;
            restorePending = false;
            sealed = true;
            closed = true;
            return;
        }
        closedNodes = nodes;
        closedAttempts = attemptRecords;
        closed = true;
        seal();
        for (var lease : List.copyOf(leases)) lease.close();
        leases.clear();
        budget.resizeNodes(nodes + reservedNodes, 0);
        nodes = 0;
        reservedNodes = 0;
        budget.resizeAttemptRecords(attemptRecords, 0);
        attemptRecords = 0;
        budget.resizeRecoveryRecords(recoveryRecords, 0);
        recoveryRecords = 0;
        budget.resizeEventWaits(eventWaits, 0);
        eventWaits = 0;
        unclaimedRestoredWaits = 0;
        loopAdmissions.clear();
        publishEvolutionUsage();
    }
}
