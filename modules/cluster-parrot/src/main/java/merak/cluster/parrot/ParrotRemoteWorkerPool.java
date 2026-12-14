package merak.cluster.parrot;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import merak.cluster.api.*;
import merak.graph.TaskReference;

/**
 * Multi-worker Parrot distributed execution pool implementing {@link RemoteTaskTransport}.
 *
 * <p>Supports round-robin dispatch across registered worker nodes, live health toggling/failover,
 * pool-wide idempotent {@code operationKey} result recording, and authoritative
 * {@link #reconcile(String, String)} queries for Merak's {@code Effect.WRITE} safety contract.
 */
public final class ParrotRemoteWorkerPool implements RemoteTaskTransport, AutoCloseable {

    @FunctionalInterface
    public interface RemoteTaskHandler {
        Map<String, Object> execute(RemoteTaskEnvelope envelope) throws Exception;
    }

    public static final class WorkerNode {
        private final String workerId;
        private final String poolName;
        private final Map<TaskReference, RemoteTaskHandler> handlers = new ConcurrentHashMap<>();
        private final AtomicBoolean healthy = new AtomicBoolean(true);

        public WorkerNode(String workerId, String poolName) {
            this.workerId = Objects.requireNonNull(workerId, "workerId");
            this.poolName = Objects.requireNonNull(poolName, "poolName");
        }

        public WorkerNode register(TaskReference ref, RemoteTaskHandler handler) {
            handlers.put(Objects.requireNonNull(ref), Objects.requireNonNull(handler));
            return this;
        }

        public String workerId() { return workerId; }
        public String poolName() { return poolName; }
        public boolean isHealthy() { return healthy.get(); }
        public void setHealthy(boolean up) { healthy.set(up); }

        RemoteTaskHandler handler(TaskReference ref) {
            return handlers.get(ref);
        }
    }

    private final Map<String, List<WorkerNode>> pools = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> rrCounters = new ConcurrentHashMap<>();
    private final Map<String, RemoteTaskResult> operationLedger = new ConcurrentHashMap<>();
    private final ExecutorService executor;

    public ParrotRemoteWorkerPool(int threads) {
        AtomicInteger seq = new AtomicInteger(1);
        this.executor =
                Executors.newFixedThreadPool(
                        Math.max(2, threads),
                        r -> {
                            Thread t = new Thread(r, "merak-parrot-worker-" + seq.getAndIncrement());
                            t.setDaemon(true);
                            return t;
                        });
    }

    public ParrotRemoteWorkerPool registerWorker(WorkerNode worker) {
        pools.computeIfAbsent(worker.poolName(), k -> new CopyOnWriteArrayList<>()).add(worker);
        return this;
    }

    @Override
    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
        // Idempotent hit: if this operationKey already completed, return the authoritative result!
        RemoteTaskResult existing = operationLedger.get(envelope.getOperationKey());
        if (existing != null && existing.getStatus() == RemoteTaskResult.Status.COMPLETED) {
            return CompletableFuture.completedStage(existing);
        }

        List<WorkerNode> workers = pools.get(envelope.getWorkerPool());
        if (workers == null || workers.isEmpty()) {
            return CompletableFuture.failedStage(
                    new IllegalStateException("No workers registered in pool: " + envelope.getWorkerPool()));
        }

        WorkerNode selected = pickHealthyWorker(envelope.getWorkerPool(), workers);
        if (selected == null) {
            return CompletableFuture.failedStage(
                    new IllegalStateException("No healthy workers available in pool: " + envelope.getWorkerPool()));
        }

        return CompletableFuture.supplyAsync(
                () -> {
                    if (!selected.isHealthy()) {
                        throw new IllegalStateException("Worker went offline: " + selected.workerId());
                    }
                    RemoteTaskHandler handler = selected.handler(envelope.taskReference());
                    if (handler == null) {
                        return RemoteTaskResult.failed(
                                envelope.getOperationKey(),
                                selected.workerId(),
                                "Task not registered on worker: " + envelope.taskReference());
                    }
                    try {
                        Map<String, Object> out = handler.execute(envelope);
                        RemoteTaskResult done =
                                RemoteTaskResult.completed(
                                        envelope.getOperationKey(),
                                        selected.workerId(),
                                        out == null ? Map.of() : out);
                        operationLedger.put(envelope.getOperationKey(), done);
                        return done;
                    } catch (Exception err) {
                        throw new CompletionException(err);
                    }
                },
                executor);
    }

    @Override
    public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
        RemoteTaskResult recorded = operationLedger.get(operationKey);
        return CompletableFuture.completedStage(
                recorded != null ? recorded : RemoteTaskResult.notStarted(operationKey));
    }

    private WorkerNode pickHealthyWorker(String poolName, List<WorkerNode> workers) {
        AtomicInteger counter = rrCounters.computeIfAbsent(poolName, k -> new AtomicInteger(0));
        int size = workers.size();
        for (int i = 0; i < size; i++) {
            int idx = Math.floorMod(counter.getAndIncrement(), size);
            WorkerNode candidate = workers.get(idx);
            if (candidate.isHealthy()) return candidate;
        }
        return null;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
