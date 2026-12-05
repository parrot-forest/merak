package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.CleanupDiagnostic;
import merak.api.CleanupSnapshot;
import java.util.ArrayDeque;
import java.util.List;

/** worker收尾可晚于owner终态；此环形历史不调用观察者或推进执行revision。 */
final class CleanupJournal {
    private final int capacity;
    private final ArrayDeque<CleanupDiagnostic> history = new ArrayDeque<>();
    private long recorded, dropped;

    CleanupJournal(int capacity) {
        if (capacity < 1)
            throw new IllegalArgumentException("Cleanup history capacity must be positive");
        this.capacity = capacity;
    }

    void record(
            AttemptIdentity attempt,
            CleanupDiagnostic.Phase phase,
            Throwable failure,
            boolean terminal) {
        String message;
        try {
            message = phase == CleanupDiagnostic.Phase.POST ? failure.getMessage() : "";
        } catch (Throwable unavailable) {
            message = "<message unavailable>";
        }
        String type = limit(failure.getClass().getName(), 256);
        message = limit(message == null ? "" : message, 512);
        synchronized (this) {
            var diagnostic =
                    new CleanupDiagnostic(
                            Math.incrementExact(recorded), attempt, phase, type, message, terminal);
            if (history.size() == capacity) {
                history.removeFirst();
                dropped++;
            }
            history.addLast(diagnostic);
            recorded = diagnostic.sequence();
        }
    }

    private static String limit(String value, int maximum) {
        return value.substring(0, Math.min(value.length(), maximum));
    }

    synchronized CleanupSnapshot snapshot() {
        return new CleanupSnapshot(capacity, recorded, dropped, List.copyOf(history));
    }
}
