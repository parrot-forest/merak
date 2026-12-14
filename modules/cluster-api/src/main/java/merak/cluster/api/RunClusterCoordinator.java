package merak.cluster.api;

import java.util.Map;
import java.util.concurrent.CompletionStage;

/**
 * Neutral control-plane cluster SPI implemented by both {@code merak-cluster-parrot} (JDBC Lease +
 * Parrot Wire 1.0) and {@code merak-cluster-akka} (Akka Cluster Sharding + JDBC Fencing).
 */
public interface RunClusterCoordinator extends AutoCloseable {
    record ClusterRunStatus(
            String runId,
            String ownerNodeId,
            long generation,
            RunLease.Status status,
            Map<String, Object> result,
            String error) {}

    String nodeId();

    /** Submits a published graph run, routing to the cluster shard/owner for {@code runId}. */
    CompletionStage<ClusterRunStatus> submit(
            String runId, String graphName, String graphVersion, Map<String, Object> parameters);

    /** Delivers an external event (e.g. human approval) to the authoritative owner of {@code runId}. */
    CompletionStage<Boolean> routeEvent(String runId, String eventKey, Map<String, Object> payload);

    /** Cancels {@code runId} on its authoritative owner node. */
    CompletionStage<Boolean> cancel(String runId);

    /** Queries authoritative cluster status for {@code runId}. */
    CompletionStage<ClusterRunStatus> status(String runId);

    @Override
    void close();
}
