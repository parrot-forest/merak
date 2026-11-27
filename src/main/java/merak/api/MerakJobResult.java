package merak.api;

import merak.core.base.ValueMap;
import merak.core.job.JobResult;
import io.vavr.control.Option;

import java.util.concurrent.TimeoutException;

public abstract class MerakJobResult extends MerakValue {
    public enum Status { SUCCEEDED, FAILED, TIMED_OUT, CANCELLED }
    private java.util.UUID jobId;
    private String name;
    private Status status;
    private java.util.Map<String, Values> outputs = java.util.Map.of();
    private Throwable cause;
    private java.time.Duration elapsed = java.time.Duration.ZERO;

    public static MerakJobResult completed(java.util.UUID id, String name, Status status,
                                           java.util.Map<String, Values> outputs, Values result,
                                           Throwable cause, java.time.Duration elapsed) {
        MerakJobResult value = switch (status) {
            case SUCCEEDED -> succeed();
            case TIMED_OUT -> new JobTimeout();
            case FAILED, CANCELLED -> failed(cause);
        };
        value.jobId = id; value.name = name; value.status = status;
        value.outputs = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(outputs));
        value.cause = cause; value.elapsed = elapsed;
        value.replace(result.toValueMap());
        if (cause != null) value.setObject(cause);
        return value;
    }
    public java.util.UUID jobId() { return jobId; }
    public String name() { return name; }
    public Status status() { return status == null ? (failed ? Status.FAILED : Status.SUCCEEDED) : status; }
    public java.util.Map<String, Values> outputs() { return outputs; }
    public Values result() { return Values.from(this); }
    public Throwable cause() { return cause; }
    public java.time.Duration elapsed() { return elapsed; }
    public java.util.Optional<Throwable> exception() { return java.util.Optional.ofNullable(cause); }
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

    public static  JobTimeout timeout(TimeoutException exception, long timeout) {
        JobTimeout e = new JobTimeout(exception);
        e.setLong(timeout);
        return e;
    }

    @Override
    public String toString() {
        return "MerakJobResult(" + this.getClass().getSimpleName() + "){" +
                "failed=" + failed +
                " result=" + super.toString() +
                '}';
    }


    public static class JobSucceed<T> extends MerakJobResult {
        public JobSucceed() {
            super(false);
        }
        public JobSucceed(T result) {
            super(false, result);
        }
        public JobSucceed<T> replace(JobResult result) {
            super.replace(result);
            return this;
        }
    }

    public static class JobFailed<T extends Throwable> extends MerakJobResult {
        public JobFailed() {
            super(true);
        }

        public JobFailed(T exception) {
            super(true, exception);
        }

        public Option<T> getException() {
            return getResultData();
        }
    }

    public static class JobTimeout extends MerakJobResult {
        public JobTimeout() {
            super(true);
        }

        public JobTimeout(TimeoutException exception) {
            super(true, exception);
        }

        public Option<TimeoutException> getException() {
            return getResultData();
        }
    }

    private final boolean failed;

    MerakJobResult(boolean failed) {
        this.failed = failed;
    }

    MerakJobResult(boolean failed, Object resultData) {
        this.failed = failed;
        if (resultData instanceof Throwable failure) cause = failure;
        setObject(resultData);
    }

    public boolean isSucceed() {
        return !this.failed;
    }

    public boolean isFailed() {
        return this.failed;
    }

    public <T> Option<T> getResultData() {
        return getObject().map(o -> (T)o);
    }

    public <T> Option<T> getResultData(String key) {
        return getObject(key).map(o -> (T)o);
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
