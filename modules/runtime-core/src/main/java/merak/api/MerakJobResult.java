package merak.api;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** 运行终态的不可变浅快照；业务载荷对象仍遵守 Values 的调用方所有权合同。 */
public final class MerakJobResult {
    public enum Status {
        SUCCEEDED,
        FAILED,
        TIMED_OUT,
        CANCELLED
    }

    private final UUID jobId;
    private final String name;
    private final Status status;
    private final Map<String, Values> outputs;
    private final Values result;
    private final Throwable cause;
    private final Duration elapsed;
    private final Duration configuredTimeout;

    private MerakJobResult(
            UUID jobId,
            String name,
            Status status,
            Map<String, Values> outputs,
            Values result,
            Throwable cause,
            Duration elapsed,
            Duration configuredTimeout) {
        this.jobId = Objects.requireNonNull(jobId, "jobId");
        this.name = Objects.requireNonNull(name, "name");
        this.status = Objects.requireNonNull(status, "status");
        this.elapsed = Objects.requireNonNull(elapsed, "elapsed");
        if (elapsed.isNegative() || (configuredTimeout != null && configuredTimeout.isNegative())) {
            throw new IllegalArgumentException("Negative timing metadata");
        }
        var snapshot = new LinkedHashMap<String, Values>();
        Objects.requireNonNull(outputs, "outputs")
                .forEach(
                        (node, values) ->
                                snapshot.put(
                                        Objects.requireNonNull(node, "output node"),
                                        Objects.requireNonNull(values, "output values")));
        this.outputs = Collections.unmodifiableMap(snapshot);
        this.result = Objects.requireNonNull(result, "result");
        this.cause = cause;
        this.configuredTimeout = configuredTimeout;
    }

    /** 显式提供全部终态元数据；configuredTimeout 为 null 表示该元数据不适用。 */
    public static MerakJobResult completed(
            UUID jobId,
            String name,
            Status status,
            Map<String, Values> outputs,
            Values result,
            Throwable cause,
            Duration elapsed,
            Duration configuredTimeout) {
        return new MerakJobResult(
                jobId, name, status, outputs, result, cause, elapsed, configuredTimeout);
    }

    public UUID jobId() {
        return jobId;
    }

    public String name() {
        return name;
    }

    public Status status() {
        return status;
    }

    public Map<String, Values> outputs() {
        return outputs;
    }

    public Values result() {
        return result;
    }

    public Throwable cause() {
        return cause;
    }

    public Duration elapsed() {
        return elapsed;
    }

    /** 配置阈值与实际耗时分开；ZERO 表示该次运行未配置总超时。 */
    public Optional<Duration> configuredTimeout() {
        return Optional.ofNullable(configuredTimeout);
    }

    public boolean isSucceed() {
        return status == Status.SUCCEEDED;
    }

    public boolean isFailed() {
        return status != Status.SUCCEEDED;
    }

    @Override
    public String toString() {
        return "MerakJobResult{jobId="
                + jobId
                + ", status="
                + status
                + ", elapsed="
                + elapsed
                + ", configuredTimeout="
                + configuredTimeout
                + ", outputs="
                + outputs.size()
                + ", resultKeys="
                + result.size()
                + ", causeType="
                + (cause == null ? "none" : cause.getClass().getName())
                + '}';
    }
}
