package merak.runtime;

import java.util.Objects;

/** 宿主登记的不可变执行资源描述；不携带线程、业务闭包或模型输入。 */
public record ExecutionProfile(
        String id, int version, ExecutionMode mode, int concurrency, int queueCapacity) {
    public ExecutionProfile {
        validateId(id);
        Objects.requireNonNull(mode, "mode");
        if (version < 1
                || concurrency < 1
                || queueCapacity < 0
                || (long) concurrency + queueCapacity > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid execution profile limits or version");
        }
    }

    public static void validateId(String id) {
        if (id == null || !id.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")) {
            throw new IllegalArgumentException("Invalid execution profile identifier");
        }
    }
}
