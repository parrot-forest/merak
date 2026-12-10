package merak.internal;

import java.util.ArrayList;
import java.util.List;

/** Contains only execution counts and external-operation leases, never a task or owner callback. */
final class AttemptStopProof {
    private int workers;
    private boolean ended, actorStopped;
    private int unprovenWrites;
    private boolean completedWrite;

    private record Operation(AsyncOperations.Lease lease, boolean write, int pipelineIndex) {
        boolean confirmed() {
            return write ? lease.cancellationAcknowledged() : lease.confirmed();
        }
    }

    private List<Operation> operations;

    synchronized void enter() {
        workers++;
    }

    synchronized void leave() {
        if (--workers < 0) throw new IllegalStateException("Unbalanced attempt work");
    }

    synchronized void ended() {
        ended = true;
    }

    synchronized void actorStopped(boolean unclaimed) {
        actorStopped = true;
        if (unclaimed) ended = true;
    }

    synchronized void writeEntered() {
        unprovenWrites++;
    }

    synchronized void external(AsyncOperations.Lease operation) {
        external(operation, false);
    }

    synchronized void external(AsyncOperations.Lease operation, boolean write) {
        external(operation, write, 0);
    }

    synchronized void external(AsyncOperations.Lease operation, boolean write, int pipelineIndex) {
        if (pipelineIndex < 0) throw new IllegalArgumentException("Invalid SDK pipeline index");
        if (write && --unprovenWrites < 0)
            throw new IllegalStateException("Unbalanced write entry");
        if (operations == null) operations = new ArrayList<>();
        // Keep one sticky fact for any normally completed write; later SDK cancellation cannot
        // erase it.
        operations.removeIf(
                previous -> {
                    if (!previous.lease().confirmed()) return false;
                    if (previous.write() && !previous.lease().cancellationAcknowledged())
                        completedWrite = true;
                    return true;
                });
        operations.add(new Operation(operation, write, pipelineIndex));
    }

    synchronized boolean confirmed() {
        return ended
                && actorStopped
                && workers == 0
                && unprovenWrites == 0
                && !completedWrite
                && (operations == null || operations.stream().allMatch(Operation::confirmed));
    }

    synchronized merak.api.Values checkpoint() {
        if (!confirmed())
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        return JsonConfiguration.freeze(
                merak.api.Values.copyOf(
                        java.util.Map.of(
                                "ended",
                                ended,
                                "actorStopped",
                                actorStopped,
                                "workers",
                                workers,
                                "unprovenWrites",
                                unprovenWrites,
                                "completedWrite",
                                completedWrite,
                                "operations",
                                operationData(false))));
    }

    synchronized merak.api.Values pendingCheckpoint() {
        if (!ended || !actorStopped || workers != 0 || unprovenWrites != 0 || hasCompletedWrite())
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        return JsonConfiguration.freeze(
                merak.api.Values.copyOf(
                        java.util.Map.of(
                                "ended",
                                ended,
                                "actorStopped",
                                actorStopped,
                                "workers",
                                workers,
                                "unprovenWrites",
                                unprovenWrites,
                                "completedWrite",
                                completedWrite,
                                "operations",
                                operationData(true))));
    }

    synchronized merak.api.Values effectsCheckpoint() {
        return JsonConfiguration.freeze(
                merak.api.Values.copyOf(
                        java.util.Map.of(
                                "ended",
                                ended,
                                "actorStopped",
                                actorStopped,
                                "workers",
                                workers,
                                "unprovenWrites",
                                unprovenWrites,
                                "completedWrite",
                                completedWrite,
                                "operations",
                                operationData(true))));
    }

    private List<java.util.Map<String, Object>> operationData(boolean indexed) {
        if (operations == null) return List.of();
        return operations.stream()
                .map(
                        operation -> {
                            var confirmation = operation.lease().confirmation();
                            var row = new java.util.LinkedHashMap<String, Object>();
                            if (indexed) row.put("pipelineIndex", operation.pipelineIndex());
                            row.put("write", operation.write());
                            row.put("completed", confirmation.completed());
                            row.put(
                                    "cancellationAcknowledged",
                                    confirmation.cancellationAcknowledged());
                            return java.util.Map.copyOf(row);
                        })
                .toList();
    }

    static void validateCheckpoint(merak.api.Values image) {
        CheckpointValues.fields(
                image,
                "ended",
                "actorStopped",
                "workers",
                "unprovenWrites",
                "completedWrite",
                "operations");
        if (!CheckpointValues.flag(image, "ended")
                || !CheckpointValues.flag(image, "actorStopped")
                || CheckpointValues.number(image, "workers") != 0
                || CheckpointValues.number(image, "unprovenWrites") != 0
                || CheckpointValues.flag(image, "completedWrite"))
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        for (var value : CheckpointValues.list(image, "operations")) {
            var operation = CheckpointValues.object(value);
            CheckpointValues.fields(operation, "write", "completed", "cancellationAcknowledged");
            boolean write = CheckpointValues.flag(operation, "write"),
                    completed = CheckpointValues.flag(operation, "completed"),
                    acknowledged = CheckpointValues.flag(operation, "cancellationAcknowledged");
            if (!completed || write && !acknowledged)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        }
    }

    synchronized boolean hasCompletedWrite() {
        return completedWrite
                || operations != null
                        && operations.stream()
                                .anyMatch(
                                        operation ->
                                                operation.write()
                                                        && operation.lease().confirmed()
                                                        && !operation
                                                                .lease()
                                                                .cancellationAcknowledged());
    }
}
