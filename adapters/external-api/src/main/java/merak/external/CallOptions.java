package merak.external;

import java.time.Duration;
import java.util.Objects;

/** Per-call finite timeout. Credentials and payloads do not belong in diagnostic identifiers. */
public record CallOptions(Duration timeout, String operationKey) {
    public CallOptions(Duration timeout) {
        this(timeout, "");
    }

    public CallOptions {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative())
            throw new IllegalArgumentException("A finite positive timeout is required");
        timeout.toNanos();
        Objects.requireNonNull(operationKey, "operationKey");
        if (operationKey.length() > 256
                || !operationKey.isEmpty() && !operationKey.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid operation key");
    }

    public static CallOptions within(Duration timeout) {
        return new CallOptions(timeout);
    }

    public CallOptions withOperationKey(String key) {
        return new CallOptions(timeout, key);
    }
}
