package merak.cluster.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Pure JSON-serializable remote task execution result or reconciliation response. */
public final class RemoteTaskResult {
    public enum Status {
        COMPLETED,
        NOT_STARTED,
        IN_PROGRESS,
        FAILED,
        UNKNOWN
    }

    private final String operationKey;
    private final Status status;
    private final String workerId;
    private final Map<String, Object> output;
    private final String error;

    @JsonCreator
    public RemoteTaskResult(
            @JsonProperty("operationKey") String operationKey,
            @JsonProperty("status") Status status,
            @JsonProperty("workerId") String workerId,
            @JsonProperty("output") Map<String, Object> output,
            @JsonProperty("error") String error) {
        this.operationKey = operationKey;
        this.status = status == null ? Status.UNKNOWN : status;
        this.workerId = workerId == null ? "" : workerId;
        this.output =
                output == null
                        ? Map.of()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(output));
        this.error = error == null ? "" : error;
    }

    public static RemoteTaskResult completed(
            String operationKey, String workerId, Map<String, Object> output) {
        return new RemoteTaskResult(operationKey, Status.COMPLETED, workerId, output, "");
    }

    public static RemoteTaskResult notStarted(String operationKey) {
        return new RemoteTaskResult(operationKey, Status.NOT_STARTED, "", Map.of(), "");
    }

    public static RemoteTaskResult inProgress(String operationKey, String workerId) {
        return new RemoteTaskResult(operationKey, Status.IN_PROGRESS, workerId, Map.of(), "");
    }

    public static RemoteTaskResult failed(String operationKey, String workerId, String error) {
        return new RemoteTaskResult(operationKey, Status.FAILED, workerId, Map.of(), error);
    }

    public static RemoteTaskResult unknown(String operationKey, String reason) {
        return new RemoteTaskResult(operationKey, Status.UNKNOWN, "", Map.of(), reason == null ? "unknown" : reason);
    }

    public String getOperationKey() { return operationKey; }
    public Status getStatus() { return status; }
    public String getWorkerId() { return workerId; }
    public Map<String, Object> getOutput() { return output; }
    public String getError() { return error; }
}
