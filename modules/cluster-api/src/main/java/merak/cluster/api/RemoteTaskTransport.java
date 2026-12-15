package merak.cluster.api;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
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
     * Hybrid router dispatching each {@code workerPool} prefix to its matching transport using
     * deterministic longest-prefix matching (e.g. {@code jvm.gpu.} takes priority over {@code jvm.}).
     */
    final class Composite implements RemoteTaskTransport {
        private final List<Map.Entry<String, RemoteTaskTransport>> sortedRoutes;
        private final RemoteTaskTransport fallback;

        public Composite(Map<String, RemoteTaskTransport> routesByPrefix, RemoteTaskTransport fallback) {
            Objects.requireNonNull(routesByPrefix, "routesByPrefix");
            List<Map.Entry<String, RemoteTaskTransport>> list = new ArrayList<>();
            routesByPrefix.forEach(
                    (prefix, transport) ->
                            list.add(
                                    Map.entry(
                                            Objects.requireNonNull(prefix, "prefix"),
                                            Objects.requireNonNull(transport, "transport"))));
            list.sort(
                    Comparator.<Map.Entry<String, RemoteTaskTransport>>comparingInt(
                                    e -> e.getKey().length())
                            .reversed()
                            .thenComparing(Map.Entry::getKey));
            this.sortedRoutes = List.copyOf(list);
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
            for (var entry : sortedRoutes) {
                if (pool.startsWith(entry.getKey())) {
                    return entry.getValue();
                }
            }
            if (fallback != null) return fallback;
            throw new IllegalArgumentException("No RemoteTaskTransport configured for workerPool: " + pool);
        }
    }
}
