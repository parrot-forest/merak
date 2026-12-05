package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.CancellationRegistration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** 单次尝试登记；封闭与取消对齐，动作执行由已预留容量的dispatcher承担。 */
final class CancellationScope {
    private CancellationDispatcher dispatcher;
    private final AttemptIdentity attempt;
    private final BooleanSupplier parentCancelled;
    private Consumer<CancellationScope> detached;
    private final Set<CancellationDispatcher.Slot> slots = new LinkedHashSet<>();
    private boolean closed, cancelled;

    CancellationScope(
            CancellationDispatcher dispatcher,
            AttemptIdentity attempt,
            BooleanSupplier parentCancelled,
            Consumer<CancellationScope> detached) {
        this.dispatcher = dispatcher;
        this.attempt = Objects.requireNonNull(attempt, "attempt");
        this.parentCancelled = Objects.requireNonNull(parentCancelled, "parentCancelled");
        this.detached = Objects.requireNonNull(detached, "detached");
    }

    synchronized CancellationRegistration register(Runnable action) {
        Objects.requireNonNull(action, "action");
        if (cancelled || parentCancelled.getAsBoolean())
            throw new CancellationException("Attempt cancelled");
        if (closed) throw new IllegalStateException("Attempt already completed");
        if (dispatcher == null)
            throw new UnsupportedOperationException(
                    "Cancellation actions require the engine runtime");
        var slot = dispatcher.register(action, attempt.node().runId(), attempt.node().nodeId());
        slots.add(slot);
        return () -> dismiss(slot);
    }

    private void dismiss(CancellationDispatcher.Slot slot) {
        synchronized (this) {
            slots.remove(slot);
        }
        slot.dismiss();
    }

    synchronized boolean isCancelled() {
        return cancelled || parentCancelled.getAsBoolean();
    }

    void finish() {
        close(false);
    }

    void cancel() {
        close(true);
    }

    private void close(boolean cancel) {
        List<CancellationDispatcher.Slot> pending;
        boolean signal;
        Consumer<CancellationScope> owner;
        synchronized (this) {
            if (closed) return;
            closed = true;
            cancelled = cancel || parentCancelled.getAsBoolean();
            signal = cancelled;
            pending = List.copyOf(slots);
            slots.clear();
            owner = detached;
            detached = null;
            dispatcher = null;
        }
        for (var slot : pending) {
            if (signal) slot.cancel();
            else slot.dismiss();
        }
        owner.accept(this);
    }
}
