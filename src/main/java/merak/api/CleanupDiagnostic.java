package merak.api;

import java.util.Objects;

/** 收尾错误的有界摘要；不持有Throwable、stack trace或业务对象，不修改运行终态。 */
public record CleanupDiagnostic(
        long sequence,
        AttemptIdentity attempt,
        Phase phase,
        String failureType,
        String message,
        boolean recordedAfterTerminal) {
    public enum Phase {
        POST,
        ABANDONED
    }

    public CleanupDiagnostic {
        if (sequence < 1)
            throw new IllegalArgumentException("Diagnostic sequence must be positive");
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(failureType, "failureType");
        Objects.requireNonNull(message, "message");
        if (failureType.length() > 256 || message.length() > 512)
            throw new IllegalArgumentException("Diagnostic text exceeds its bound");
    }
}
