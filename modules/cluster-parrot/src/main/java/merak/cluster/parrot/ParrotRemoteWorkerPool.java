package merak.cluster.parrot;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import merak.cluster.api.*;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Multi-worker Parrot distributed execution pool implementing {@link RemoteTaskTransport}.
 *
 * <p>Supports round-robin dispatch across registered worker nodes, live health toggling/failover,
 * deadline enforcement, atomic {@code operationKey} mutual exclusion for {@code Effect.WRITE}, and
 * authoritative {@link #reconcile(String, String)} queries returning {@code UNKNOWN} on ledger errors.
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
    private final OperationLedger operationLedger;
    private final ExecutorService executor;

    public ParrotRemoteWorkerPool(int threads) {
        this(threads, null);
    }

    public ParrotRemoteWorkerPool(int threads, OperationLedger operationLedger) {
        this.operationLedger = operationLedger != null ? operationLedger : OperationLedger.inMemory();
        int maxWorkers = Math.max(2, threads);
        AtomicInteger seq = new AtomicInteger(1);
        ThreadPoolExecutor tpe =
                new ThreadPoolExecutor(
                        maxWorkers,
                        maxWorkers,
                        60L,
                        TimeUnit.SECONDS,
                        new ArrayBlockingQueue<>(256),
                        r -> {
                            Thread t = new Thread(r, "merak-parrot-worker-" + seq.getAndIncrement());
                            t.setDaemon(true);
                            return t;
                        },
                        new ThreadPoolExecutor.AbortPolicy());
        tpe.allowCoreThreadTimeOut(true);
        this.executor = tpe;
    }

    public ParrotRemoteWorkerPool registerWorker(WorkerNode worker) {
        pools.computeIfAbsent(worker.poolName(), k -> new CopyOnWriteArrayList<>()).add(worker);
        return this;
    }

    @Override
    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
        String opKey = envelope.getOperationKey();
        Optional<RemoteTaskResult> existing = operationLedger.find(opKey);
        if (existing.isPresent() && existing.get().getStatus() == RemoteTaskResult.Status.COMPLETED) {
            return CompletableFuture.completedStage(existing.get());
        }
        if (envelope.getDeadlineEpochMs() > 0 && System.currentTimeMillis() > envelope.getDeadlineEpochMs()) {
            return CompletableFuture.completedStage(
                    RemoteTaskResult.failed(opKey, "", "Remote task deadline exceeded"));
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
                                opKey,
                                selected.workerId(),
                                "Task not registered on worker: " + envelope.taskReference());
                    }
                    if (envelope.getEffect() == TaskDescriptor.Effect.WRITE) {
                        if (!operationLedger.tryBeginInProgress(opKey, selected.workerId())) {
                            return operationLedger
                                    .find(opKey)
                                    .orElseGet(() -> RemoteTaskResult.inProgress(opKey, selected.workerId()));
                        }
                    } else {
                        operationLedger.recordInProgress(opKey, selected.workerId());
                    }
                    try {
                        Map<String, Object> out = handler.execute(envelope);
                        Map<String, Object> safeOut = out == null ? Map.of() : out;
                        RemoteTaskResult done =
                                RemoteTaskResult.completed(opKey, selected.workerId(), safeOut);
                        operationLedger.recordCompleted(opKey, selected.workerId(), safeOut);
                        return done;
                    } catch (Exception err) {
                        operationLedger.recordFailed(opKey, selected.workerId(), String.valueOf(err.getMessage()));
                        throw new CompletionException(err);
                    }
                },
                executor);
    }

    @Override
    public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
        try {
            return CompletableFuture.completedStage(
                    operationLedger
                            .find(operationKey)
                            .orElseGet(() -> RemoteTaskResult.notStarted(operationKey)));
        } catch (Exception err) {
            return CompletableFuture.completedStage(
                    RemoteTaskResult.unknown(operationKey, "Operation ledger unavailable: " + err.getMessage()));
        }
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
