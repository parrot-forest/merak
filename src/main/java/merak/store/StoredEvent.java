package merak.store;

import merak.api.Values;
import java.util.*;

/** 同事务outbox数据；eventId供接收方去重，sequence使用原运行协议序号。 */
public record StoredEvent(
        UUID eventId, UUID runId, long sequence, long revision, String type, Values metadata) {
    public StoredEvent {
        Objects.requireNonNull(eventId);
        Objects.requireNonNull(runId);
        if (sequence < 1
                || revision < 0
                || type == null
                || type.length() > 128
                || !type.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid stored event");
        metadata = merak.internal.JsonConfiguration.freeze(metadata);
    }

    @Override
    public String toString() {
        return "StoredEvent{eventId="
                + eventId
                + ", runId="
                + runId
                + ", sequence="
                + sequence
                + ", revision="
                + revision
                + ", type="
                + type
                + "}";
    }
}
