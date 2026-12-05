package merak.api;

import merak.graph.ConfigurationSchema;
import merak.internal.JsonConfiguration;
import java.time.Duration;
import java.util.Objects;

/** 节点末尾的有限事件等待；metadata可用于公开审批提示，不应放入凭证。 */
public record WaitRequest(
        String key,
        Values metadata,
        ConfigurationSchema eventSchema,
        Duration timeout,
        int maxEventBytes) {
    public WaitRequest {
        if (key == null || key.length() > 256 || !key.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid event key");
        metadata = JsonConfiguration.freeze(metadata);
        Objects.requireNonNull(eventSchema, "eventSchema");
        if (merak.internal.Durations.checkedNanos(timeout) == 0
                || maxEventBytes < 2
                || maxEventBytes > 1_048_576)
            throw new IllegalArgumentException("Event waits require finite limits");
        merak.internal.ExpansionValues.bytes(metadata.asMap(), maxEventBytes);
    }

    @Override
    public String toString() {
        return "WaitRequest{key=" + key + ", timeout=" + timeout + "}";
    }
}
