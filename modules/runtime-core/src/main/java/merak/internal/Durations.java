package merak.internal;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** 检查纳秒范围，不能把溢出的超时饱和成另一个合法值。 */
public final class Durations {
    private Durations() {}

    public static long checkedNanos(long value, TimeUnit unit) {
        if (value < 0 || unit == null)
            throw new IllegalArgumentException("Invalid timeout or time unit");
        try {
            return checkedNanos(Duration.of(value, unit.toChronoUnit()));
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(
                    "Timeout exceeds the supported nanosecond range", overflow);
        }
    }

    public static long checkedNanos(Duration value) {
        Objects.requireNonNull(value, "timeout");
        if (value.isNegative()) throw new IllegalArgumentException("Timeout must not be negative");
        try {
            return value.toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(
                    "Timeout exceeds the supported nanosecond range", overflow);
        }
    }
}
