package merak.agent;

import java.util.*;

/** 供应商按稳定操作键查询的事实；NOT_STARTED必须原子围栏旧owner，保证旧请求此后不能发生效果。 */
public record AgentOperationResolution<T>(Status status, Optional<T> result) {
    public enum Status {
        COMPLETED,
        NOT_STARTED,
        UNKNOWN
    }

    public AgentOperationResolution {
        Objects.requireNonNull(status);
        Objects.requireNonNull(result);
        if ((status == Status.COMPLETED) != result.isPresent())
            throw new IllegalArgumentException("Invalid operation resolution");
    }

    public static <T> AgentOperationResolution<T> completed(T result) {
        return new AgentOperationResolution<>(Status.COMPLETED, Optional.of(result));
    }

    public static <T> AgentOperationResolution<T> notStarted() {
        return new AgentOperationResolution<>(Status.NOT_STARTED, Optional.empty());
    }

    public static <T> AgentOperationResolution<T> unknown() {
        return new AgentOperationResolution<>(Status.UNKNOWN, Optional.empty());
    }
}
