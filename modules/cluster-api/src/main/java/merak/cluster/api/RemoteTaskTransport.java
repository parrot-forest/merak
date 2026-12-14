package merak.cluster.api;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/**
 * Neutral SPI for dispatching {@link ExecutionPlacement.Mode#REMOTE} tasks/tools to distributed
 * worker pools (Parrot Wire 1.0, Akka/Pekko Cluster Receptionist, or Hybrid).
 */
public interface RemoteTaskTransport {
    CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope);

    /** Queries the remote worker pool for the authoritative state of an {@code operationKey}. */
    CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey);

    /**
     * Hybrid router dispatching each {@code workerPool} prefix to its matching transport (e.g.
     * {@code jvm.*} over Akka Cluster Receptionist and {@code parrot.*} / {@code python.*} /
     * {@code scheme.*} over Parrot Wire 1.0).
     */
    final class Composite implements RemoteTaskTransport {
        private final Map<String, RemoteTaskTransport> routesByPrefix;
        private final RemoteTaskTransport fallback;

        public Composite(Map<String, RemoteTaskTransport> routesByPrefix, RemoteTaskTransport fallback) {
            this.routesByPrefix = Map.copyOf(Objects.requireNonNull(routesByPrefix));
            this.fallback = fallback;
        }

        @Override
        public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
            return resolve(envelope.getWorkerPool()).dispatch(envelope);
        }

        @Override
        public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
            return resolve(workerPool).reconcile(workerPool, operationKey);
        }

        private RemoteTaskTransport resolve(String pool) {
            for (var entry : routesByPrefix.entrySet()) {
                if (pool.startsWith(entry.getKey())) {
                    return entry.getValue();
                }
            }
            if (fallback != null) return fallback;
            throw new IllegalArgumentException("No RemoteTaskTransport configured for workerPool: " + pool);
        }
    }
}
