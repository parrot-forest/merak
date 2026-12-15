package merak.cluster.api;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import merak.agent.*;
import merak.api.Values;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Merak {@link ReconcilingToolClient} that offloads tool execution to a distributed
 * {@link RemoteTaskTransport} while strictly preserving Merak's reliability contracts:
 *
 * <ul>
 *   <li>Fail-closed {@link JdbcRunLeaseStore} fencing {@code generation} verification before EVERY
 *       dispatch and retry (when {@code leaseStore != null}, a non-null {@code leaseSupplier} and
 *       active non-expired lease are mandatory);</li>
 *   <li>For {@link TaskDescriptor.Effect#READ_ONLY} / {@link TaskDescriptor.Effect#PURE}, retries
 *       on another worker with bounded backoff upon transient transport failure;</li>
 *   <li>For {@link TaskDescriptor.Effect#WRITE}, NEVER blindly retries — relies on
 *       {@link #reconcile(ToolCall, AgentCallContext)} against the remote pool's operationKey
 *       ledger, mapping any unreachable/failed reconciliation strictly to {@code UNKNOWN}.</li>
 * </ul>
 */
public final class RemoteTaskClient implements ReconcilingToolClient {
    private static final long BASE_RETRY_BACKOFF_MS = 25L;

    private final String workerPool;
    private final TaskDescriptor.Effect effect;
    private final RemoteTaskTransport transport;
    private final Supplier<RunLease> leaseSupplier;
    private final JdbcRunLeaseStore leaseStore;
    private final int maxReadRetries;

    public RemoteTaskClient(
            String workerPool,
            TaskDescriptor.Effect effect,
            RemoteTaskTransport transport,
            Supplier<RunLease> leaseSupplier,
            JdbcRunLeaseStore leaseStore,
            int maxReadRetries) {
        this.workerPool = Objects.requireNonNull(workerPool, "workerPool");
        this.effect = Objects.requireNonNull(effect, "effect");
        this.transport = Objects.requireNonNull(transport, "transport");
        if (leaseStore != null && leaseSupplier == null) {
            throw new IllegalArgumentException(
                    "leaseSupplier is required when leaseStore fencing is enabled");
        }
        this.leaseSupplier = leaseSupplier;
        this.leaseStore = leaseStore;
        this.maxReadRetries = Math.max(0, maxReadRetries);
    }

    @Override
    public TaskReference recoveryReference() {
        return new TaskReference("merak.remote.reconcile." + workerPool, "1");
    }

    @Override
    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
        RunLease lease = verifyLeaseOrNull();
        if (leaseStore != null && lease == null) {
            return CompletableFuture.failedStage(
                    new IllegalStateException(
                            "Stale or missing owner lease fenced out before remote dispatch"));
        }
        String runId = lease != null ? lease.runId() : "local";
        long gen = lease != null ? lease.generation() : 1L;
        String opKey = context != null ? context.operationKey() : call.id();

        RemoteTaskEnvelope env =
                new RemoteTaskEnvelope(
                        opKey,
                        runId,
                        gen,
                        workerPool,
                        call.tool().type(),
                        call.tool().version(),
                        effect,
                        call.arguments().asMap(),
                        Instant.now().plusSeconds(30).toEpochMilli(),
                        "");
        int retries =
                (effect == TaskDescriptor.Effect.READ_ONLY || effect == TaskDescriptor.Effect.PURE)
                        ? maxReadRetries
                        : 0;
        return dispatchWithPolicy(env, retries, 0);
    }

    private RunLease verifyLeaseOrNull() {
        RunLease lease = leaseSupplier != null ? leaseSupplier.get() : null;
        if (leaseStore != null) {
            if (lease == null
                    || !leaseStore.verifyGeneration(
                            lease.runId(), lease.ownerNodeId(), lease.generation())) {
                return null;
            }
        }
        return lease;
    }

    private CompletionStage<Values> dispatchWithPolicy(
            RemoteTaskEnvelope env, int retriesLeft, int attempt) {
        if (attempt > 0 && leaseStore != null && verifyLeaseOrNull() == null) {
            return CompletableFuture.failedStage(
                    new IllegalStateException(
                            "Owner generation fenced out before retry attempt " + attempt));
        }
        return transport
                .dispatch(env)
                .handle(
                        (res, err) -> {
                            if (err != null) {
                                if (retriesLeft > 0) {
                                    return scheduleRetry(env, retriesLeft - 1, attempt + 1);
                                }
                                return CompletableFuture.<Values>failedStage(err);
                            }
                            if (res.getStatus() == RemoteTaskResult.Status.COMPLETED) {
                                return CompletableFuture.completedStage(Values.copyOf(res.getOutput()));
                            }
                            if (retriesLeft > 0) {
                                return scheduleRetry(env, retriesLeft - 1, attempt + 1);
                            }
                            return CompletableFuture.<Values>failedStage(
                                    new IllegalStateException("Remote task failed: " + res.getError()));
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Values> scheduleRetry(
            RemoteTaskEnvelope env, int nextRetriesLeft, int nextAttempt) {
        long delayMs = Math.min(500L, BASE_RETRY_BACKOFF_MS * (1L << Math.min(4, nextAttempt - 1)));
        CompletableFuture<Void> timer = new CompletableFuture<>();
        CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS)
                .execute(() -> timer.complete(null));
        return timer.thenCompose(ignored -> dispatchWithPolicy(env, nextRetriesLeft, nextAttempt));
    }

    @Override
    public CompletionStage<AgentOperationResolution<Values>> reconcile(
            ToolCall call, AgentCallContext context) {
        String opKey = context != null ? context.operationKey() : call.id();
        return transport
                .reconcile(workerPool, opKey)
                .handle(
                        (res, err) -> {
                            if (err != null || res == null) {
                                return AgentOperationResolution.<Values>unknown();
                            }
                            return switch (res.getStatus()) {
                                case COMPLETED -> AgentOperationResolution.completed(
                                        Values.copyOf(res.getOutput()));
                                case NOT_STARTED -> AgentOperationResolution.notStarted();
                                case IN_PROGRESS, FAILED, UNKNOWN -> AgentOperationResolution.unknown();
                            };
                        });
    }
}
