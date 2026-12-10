package merak.api;

import java.util.*;

/** 等待完成后作为原节点output提供给后继，不能覆盖保留键。 */
public record WaitResult(UUID waitId, UUID eventId, String key, Values payload) {
    public static final String OUTPUT_KEY = "event";

    public WaitResult {
        Objects.requireNonNull(waitId);
        Objects.requireNonNull(eventId);
        if (key == null || key.length() > 256 || !key.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid event key");
        payload = merak.internal.JsonConfiguration.freeze(payload);
    }

    public Values toValues() {
        return Values.of(
                OUTPUT_KEY,
                Map.of(
                        "formatVersion",
                        1,
                        "waitId",
                        waitId.toString(),
                        "eventId",
                        eventId.toString(),
                        "key",
                        key,
                        "payload",
                        payload.asMap()));
    }

    public static WaitResult from(Values output) {
        var data = merak.internal.JsonConfiguration.freeze(output).require(OUTPUT_KEY, Map.class);
        if (!data.keySet().equals(Set.of("formatVersion", "waitId", "eventId", "key", "payload"))
                || !Integer.valueOf(1).equals(data.get("formatVersion"))
                || !(data.get("waitId") instanceof String wait)
                || !(data.get("eventId") instanceof String event)
                || !(data.get("key") instanceof String key)
                || !(data.get("payload") instanceof Map<?, ?> raw))
            throw new IllegalArgumentException("Invalid wait result");
        var payload = new LinkedHashMap<String, Object>();
        for (var entry : raw.entrySet()) {
            if (!(entry.getKey() instanceof String name))
                throw new IllegalArgumentException("Invalid event payload");
            payload.put(name, entry.getValue());
        }
        return new WaitResult(
                UUID.fromString(wait), UUID.fromString(event), key, Values.copyOf(payload));
    }
}
