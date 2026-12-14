package merak.cluster.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Pure JSON-serializable remote task lease envelope (NO Java native serialization, NO host
 * credentials or closures). Sent over Parrot Wire 1.0 or Akka/Pekko Cluster Receptionist.
 */
public final class RemoteTaskEnvelope {
    private final String operationKey;
    private final String runId;
    private final long fencingGeneration;
    private final String workerPool;
    private final String taskType;
    private final String taskVersion;
    private final TaskDescriptor.Effect effect;
    private final Map<String, Object> arguments;
    private final long deadlineEpochMs;
    private final String traceParent;

    @JsonCreator
    public RemoteTaskEnvelope(
            @JsonProperty("operationKey") String operationKey,
            @JsonProperty("runId") String runId,
            @JsonProperty("fencingGeneration") long fencingGeneration,
            @JsonProperty("workerPool") String workerPool,
            @JsonProperty("taskType") String taskType,
            @JsonProperty("taskVersion") String taskVersion,
            @JsonProperty("effect") TaskDescriptor.Effect effect,
            @JsonProperty("arguments") Map<String, Object> arguments,
            @JsonProperty("deadlineEpochMs") long deadlineEpochMs,
            @JsonProperty("traceParent") String traceParent) {
        if (operationKey == null || operationKey.isBlank()) {
            throw new IllegalArgumentException("operationKey required");
        }
        if (runId == null || runId.isBlank()) throw new IllegalArgumentException("runId required");
        if (fencingGeneration < 1) throw new IllegalArgumentException("fencingGeneration must be >= 1");
        if (workerPool == null || workerPool.isBlank()) {
            throw new IllegalArgumentException("workerPool required");
        }
        if (taskType == null || taskType.isBlank()) throw new IllegalArgumentException("taskType required");
        if (taskVersion == null || taskVersion.isBlank()) {
            throw new IllegalArgumentException("taskVersion required");
        }
        this.operationKey = operationKey;
        this.runId = runId;
        this.fencingGeneration = fencingGeneration;
        this.workerPool = workerPool;
        this.taskType = taskType;
        this.taskVersion = taskVersion;
        this.effect = Objects.requireNonNull(effect, "effect");
        this.arguments =
                arguments == null
                        ? Map.of()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(arguments));
        this.deadlineEpochMs = deadlineEpochMs;
        this.traceParent = traceParent == null ? "" : traceParent;
    }

    public String getOperationKey() { return operationKey; }
    public String getRunId() { return runId; }
    public long getFencingGeneration() { return fencingGeneration; }
    public String getWorkerPool() { return workerPool; }
    public String getTaskType() { return taskType; }
    public String getTaskVersion() { return taskVersion; }
    public TaskDescriptor.Effect getEffect() { return effect; }
    public Map<String, Object> getArguments() { return arguments; }
    public long getDeadlineEpochMs() { return deadlineEpochMs; }
    public String getTraceParent() { return traceParent; }

    public TaskReference taskReference() {
        return new TaskReference(taskType, taskVersion);
    }
}
