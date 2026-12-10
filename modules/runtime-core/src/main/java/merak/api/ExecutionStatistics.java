package merak.api;

import merak.runtime.ExecutionProfile;

/** 宿主执行资源的逻辑排队、真实业务栈及尚未退出包装占用；不把Future取消当额度归还。 */
public record ExecutionStatistics(
        ExecutionProfile profile, int queued, int running, int retainedSlots, boolean closed) {
    public ExecutionStatistics {
        java.util.Objects.requireNonNull(profile, "profile");
        if (queued < 0 || running < 0 || retainedSlots < 0) {
            throw new IllegalArgumentException("Execution resource counts cannot be negative");
        }
    }
}
