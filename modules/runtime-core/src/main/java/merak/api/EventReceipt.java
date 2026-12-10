package merak.api;

import java.util.*;

/** 接纳回执由原协调owner产生；提交到邮箱不等于已接纳，更不等于已持久化。 */
public record EventReceipt(UUID eventId, Status status) {
    public enum Status {
        ACCEPTED,
        DUPLICATE,
        UNKNOWN_WAIT,
        WRONG_IDENTITY,
        EXPIRED,
        INVALID_PAYLOAD,
        TERMINAL
    }

    public EventReceipt {
        Objects.requireNonNull(eventId);
        Objects.requireNonNull(status);
    }
}
