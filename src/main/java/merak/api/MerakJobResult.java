package merak.api;

import merak.core.base.ValueMap;
import merak.core.job.JobResult;
import io.vavr.control.Option;

import java.util.concurrent.TimeoutException;

public abstract class MerakJobResult extends MerakValue {
    public enum Status {
        SUCCEEDED,
        FAILED,
        TIMED_OUT,
        CANCELLED
    }

    private java.util.UUID jobId;
    private String name;
    private Status status;
    private java.util.Map<String, Values> outputs = java.util.Map.of();
    private Throwable cause;
    private java.time.Duration elapsed = java.time.Duration.ZERO;
    private java.time.Duration configuredTimeout;
    private Values immutableResult;

    public static MerakJobResult completed(
            java.util.UUID id,
            String name,
            Status status,
            java.util.Map<String, Values> outputs,
            Values result,
            Throwable cause,
            java.time.Duration elapsed) {
        return completed(id, name, status, outputs, result, cause, elapsed, null);
    }

    public static MerakJobResult completed(
            java.util.UUID id,
            String name,
            Status status,
            java.util.Map<String, Values> outputs,
            Values result,
            Throwable cause,
            java.time.Duration elapsed,
            java.time.Duration timeout) {
        java.util.Objects.requireNonNull(status, "status");
        java.util.Objects.requireNonNull(elapsed, "elapsed");
        if (elapsed.isNegative() || (timeout != null && timeout.isNegative()))
            throw new IllegalArgumentException("Negative timing metadata");
        MerakJobResult value =
                switch (status) {
                    case SUCCEEDED -> succeed();
                    case TIMED_OUT -> new JobTimeout();
                    case FAILED, CANCELLED -> failed(cause);
                };
        value.jobId = id;
        value.name = name;
        value.status = status;
        value.outputs =
                java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(outputs));
        value.cause = cause;
        value.elapsed = elapsed;
        value.configuredTimeout = timeout;
        result.copyTo(value);
        value.freezeValues();
        value.immutableResult = result;
        return value;
    }

    public java.util.UUID jobId() {
        return jobId;
    }

    public String name() {
        return name;
    }

    public Status status() {
        return status;
    }

    public java.util.Map<String, Values> outputs() {
        return outputs;
    }

    public Values result() {
        return immutableResult == null ? Values.from(this) : immutableResult;
    }

    public Throwable cause() {
        return cause;
    }

    public java.time.Duration elapsed() {
        return elapsed;
    }

    /** 配置阈值与实际耗时分开；ZERO代表该次运行未配置总超时。 */
    public java.util.Optional<java.time.Duration> configuredTimeout() {
        return java.util.Optional.ofNullable(configuredTimeout);
    }

    public java.util.Optional<Throwable> exception() {
        return java.util.Optional.ofNullable(cause);
    }

    public static <T> JobSucceed<T> succeed() {
        return new JobSucceed<>();
    }

    public static <T> JobSucceed<T> succeed(T result) {
        return new JobSucceed<>(result);
    }

    public static <T extends Throwable> JobFailed<T> failed() {
        return new JobFailed<>();
    }

    public static <T extends Throwable> JobFailed<T> failed(T exception) {
        return new JobFailed<T>(exception);
    }

    public static JobTimeout timeout(TimeoutException exception, long timeout) {
        if (timeout < 0) throw new IllegalArgumentException("Timeout must not be negative");
        JobTimeout e = new JobTimeout(exception);
        ((MerakJobResult) e).configuredTimeout = java.time.Duration.ofMillis(timeout);
        return e;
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
                + getSize()
                + ", causeType="
                + (cause == null ? "none" : cause.getClass().getName())
                + '}';
    }

    public static class JobSucceed<T> extends MerakJobResult {
        public JobSucceed() {
            super(Status.SUCCEEDED, null);
        }

        public JobSucceed(T result) {
            super(Status.SUCCEEDED, result);
        }

        public JobSucceed<T> replace(JobResult result) {
            super.replace(result);
            return this;
        }
    }

    public static class JobFailed<T extends Throwable> extends MerakJobResult {
        public JobFailed() {
            super(Status.FAILED, null);
        }

        public JobFailed(T exception) {
            super(Status.FAILED, exception);
        }

        public Option<T> getException() {
            return Option.of(cause()).map(failure -> (T) failure);
        }
    }

    public static class JobTimeout extends MerakJobResult {
        public JobTimeout() {
            super(Status.TIMED_OUT, null);
        }

        public JobTimeout(TimeoutException exception) {
            super(Status.TIMED_OUT, exception);
        }

        public Option<TimeoutException> getException() {
            return Option.of(cause())
                    .filter(TimeoutException.class::isInstance)
                    .map(TimeoutException.class::cast);
        }
    }

    private final boolean failed;

    MerakJobResult(Status status, Object resultData) {
        this.status = status;
        this.failed = status != Status.SUCCEEDED;
        if (status != Status.SUCCEEDED && resultData instanceof Throwable failure) cause = failure;
        setObject(resultData);
    }

    public boolean isSucceed() {
        return !this.failed;
    }

    public boolean isFailed() {
        return this.failed;
    }

    public <T> Option<T> getResultData() {
        return getObject().map(o -> (T) o);
    }

    public <T> Option<T> getResultData(String key) {
        return getObject(key).map(o -> (T) o);
    }

    public Option<Boolean> getResultBoolean(String key) {
        return getBoolean(key);
    }

    public Option<Boolean> getResultBoolean() {
        return getBoolean();
    }

    public Option<Integer> getResultInteger(String key) {
        return getInteger(key);
    }

    public Option<Integer> getResultInteger() {
        return getInteger();
    }

    public Option<String> getResultString(String key) {
        return getString(key);
    }

    public Option<String> getResultString() {
        return getString();
    }

    public Option<Double> getResultDouble(String key) {
        return getDouble(key);
    }

    public Option<Double> getResultDouble() {
        return getDouble();
    }
}
