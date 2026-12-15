package merak.cluster.api;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import merak.api.AttemptIdentity;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.api.Values;
import merak.graph.NodePlacement;
import merak.graph.RemoteNodeDispatcher;
import merak.graph.TaskDescriptor;

/**
 * Factory bridging {@link NodePlacement} / {@link RemoteNodeDispatcher} in {@code runtime-core} to
 * any distributed {@link RemoteTaskTransport} ({@code HttpRemoteTaskTransport},
 * {@code AkkaClusterWorkerPool}, {@code ParrotRemoteWorkerPool}, or {@link RemoteTaskTransport.Composite})
 * so ordinary Merak DAG nodes (Java, JSON, and Scheme graphs) execute declaratively on remote
 * worker pools with fencing-token protection and effect-aware retry/reconciliation semantics.
 */
public final class RemoteNodeDispatchers {
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private RemoteNodeDispatchers() {}

    public static RemoteNodeDispatcher using(RemoteTaskTransport transport) {
        return using(transport, null, null, 2, DEFAULT_TIMEOUT);
    }

    public static RemoteNodeDispatcher using(
            RemoteTaskTransport transport,
            Supplier<RunLease> leaseSupplier,
            JdbcRunLeaseStore leaseStore,
            int maxReadRetries) {
        return using(transport, leaseSupplier, leaseStore, maxReadRetries, DEFAULT_TIMEOUT);
    }

    public static RemoteNodeDispatcher using(
            RemoteTaskTransport transport,
            Supplier<RunLease> leaseSupplier,
            JdbcRunLeaseStore leaseStore,
            int maxReadRetries,
            Duration timeout) {
        Objects.requireNonNull(transport, "transport");
        if (leaseStore != null && leaseSupplier == null) {
            throw new IllegalArgumentException(
                    "leaseSupplier is required when leaseStore fencing is enabled");
        }
        Duration effectiveTimeout =
                (timeout == null || timeout.isZero() || timeout.isNegative()) ? DEFAULT_TIMEOUT : timeout;
        int safeReadRetries = Math.max(0, maxReadRetries);
        return (descriptor, placement, configuration) ->
                new RemoteNodeTask(
                        descriptor,
                        placement,
                        configuration,
                        transport,
                        leaseSupplier,
                        leaseStore,
                        safeReadRetries,
                        effectiveTimeout);
    }

    /** Ordinary Merak {@link Task} that dispatches a DAG node to a remote worker pool. */
    public static final class RemoteNodeTask implements Task {
        private final TaskDescriptor descriptor;
        private final NodePlacement placement;
        private final Values configuration;
        private final RemoteTaskTransport transport;
        private final Supplier<RunLease> leaseSupplier;
        private final JdbcRunLeaseStore leaseStore;
        private final int maxReadRetries;
        private final Duration timeout;

        RemoteNodeTask(
                TaskDescriptor descriptor,
                NodePlacement placement,
                Values configuration,
                RemoteTaskTransport transport,
                Supplier<RunLease> leaseSupplier,
                JdbcRunLeaseStore leaseStore,
                int maxReadRetries,
                Duration timeout) {
            this.descriptor = Objects.requireNonNull(descriptor, "descriptor");
            this.placement = Objects.requireNonNull(placement, "placement");
            this.configuration = configuration == null ? Values.empty() : configuration;
            this.transport = Objects.requireNonNull(transport, "transport");
            this.leaseSupplier = leaseSupplier;
            this.leaseStore = leaseStore;
            this.maxReadRetries = maxReadRetries;
            this.timeout = timeout;
        }

        @Override
        public void execute(MerakTaskContext context) throws Exception {
            context.checkCancelled();
            RunLease lease = leaseSupplier != null ? leaseSupplier.get() : null;
            if (leaseStore != null
                    && (lease == null
                            || !leaseStore.verifyGeneration(
                                    lease.runId(), lease.ownerNodeId(), lease.generation()))) {
                throw new IllegalStateException(
                        "Stale or missing owner lease fenced out before remote DAG node dispatch: "
                                + context.nodeId());
            }
            String runId = lease != null ? lease.runId() : String.valueOf(context.jobId());
            long gen = lease != null ? lease.generation() : 1L;
            String opKey = operationKeyFor(context);

            Map<String, Object> args = new LinkedHashMap<>();
            args.putAll(context.parameters().asMap());
            for (Values pred : context.inputs().values()) {
                args.putAll(pred.asMap());
            }
            args.putAll(context.boundInputs().asMap());
            args.putAll(configuration.asMap());
            if (!placement.tags().isEmpty()) {
                args.put("_placementTags", placement.tags().stream().sorted().toList());
            }

            RemoteTaskEnvelope env =
                    new RemoteTaskEnvelope(
                            opKey,
                            runId,
                            gen,
                            placement.workerPool(),
                            descriptor.reference().type(),
                            descriptor.reference().version(),
                            descriptor.effect(),
                            args,
                            Instant.now().plus(timeout).toEpochMilli(),
                            "");

            int retriesLeft =
                    (descriptor.effect() == TaskDescriptor.Effect.READ_ONLY
                                    || descriptor.effect() == TaskDescriptor.Effect.PURE)
                            ? maxReadRetries
                            : 0;

            Throwable lastError = null;
            for (int attempt = 0; attempt <= retriesLeft; attempt++) {
                context.checkCancelled();
                if (attempt > 0 && leaseStore != null) {
                    RunLease refreshed = leaseSupplier.get();
                    if (refreshed == null
                            || !leaseStore.verifyGeneration(
                                    refreshed.runId(), refreshed.ownerNodeId(), refreshed.generation())) {
                        throw new IllegalStateException(
                                "Owner generation fenced out before remote DAG retry: " + context.nodeId());
                    }
                    Thread.sleep(Math.min(500L, 25L * (1L << Math.min(4, attempt - 1))));
                }
                try {
                    RemoteTaskResult result =
                            transport
                                    .dispatch(env)
                                    .toCompletableFuture()
                                    .get(timeout.toNanos(), TimeUnit.NANOSECONDS);
                    if (result.getStatus() == RemoteTaskResult.Status.COMPLETED) {
                        result.getOutput()
                                .forEach(
                                        (k, v) -> {
                                            if (k != null && v != null) context.setOutput(k, v);
                                        });
                        return;
                    }
                    lastError = new IllegalStateException("Remote DAG node failed: " + result.getError());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw interrupted;
                } catch (Exception err) {
                    lastError = err;
                }
            }
            if (lastError instanceof Exception ex) throw ex;
            throw new IllegalStateException("Remote DAG node execution failed: " + context.nodeId(), lastError);
        }

        private static String operationKeyFor(MerakTaskContext context) {
            return context.attemptIdentity()
                    .map(AttemptIdentity::node)
                    .map(
                            n ->
                                    "merak.node.v1."
                                            + n.runId()
                                            + ":"
                                            + n.path()
                                            + ":"
                                            + n.nodeId()
                                            + ":"
                                            + n.iteration()
                                            + ":"
                                            + n.generation())
                    .orElseGet(() -> "merak.node.v1." + context.jobId() + ":" + context.nodeId());
        }
    }
}
