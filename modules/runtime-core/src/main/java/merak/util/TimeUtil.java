package merak.util;

public class TimeUtil {
    public static long currentNanoTime() {
        return System.nanoTime();
    }

    public static java.time.Duration elapsedSince(long started) {
        return elapsedBetween(started, currentNanoTime());
    }

    /** nanoTime允许负起点及有符号回绕；仅支持小于2^63纳秒的间隔。 */
    public static java.time.Duration elapsedBetween(long started, long finished) {
        long elapsed = finished - started;
        if (elapsed < 0)
            throw new IllegalArgumentException(
                    "Elapsed interval must be nonnegative and less than 2^63 nanoseconds");
        return java.time.Duration.ofNanos(elapsed);
    }
}
