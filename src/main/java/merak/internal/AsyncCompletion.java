package merak.internal;

import merak.api.TaskOutcome;
import java.util.concurrent.atomic.AtomicReference;

/** 外部stage仅保留此桥；detach后不再保留引擎、流水线或业务工厂。 */
final class AsyncCompletion {
    record Signal(TaskOutcome outcome, Throwable failure) {}

    private final AtomicReference<Signal> signal = new AtomicReference<>();
    private final AtomicReference<AsyncContinuations.Ticket> ticket;
    private final AsyncOperations.Lease operation;
    private final boolean preparation;
    private final java.util.concurrent.atomic.AtomicBoolean received =
            new java.util.concurrent.atomic.AtomicBoolean();

    AsyncCompletion(AsyncContinuations.Ticket ticket, AsyncOperations.Lease operation) {
        this(ticket, operation, false);
    }

    AsyncCompletion(
            AsyncContinuations.Ticket ticket,
            AsyncOperations.Lease operation,
            boolean preparation) {
        this.ticket = new AtomicReference<>(ticket);
        this.operation = operation;
        this.preparation = preparation;
    }

    void accept(TaskOutcome outcome, Throwable failure) {
        if (!received.compareAndSet(false, true)) return;
        if (!preparation) operation.complete(failure);
        else if (failure != null) operation.complete(null);
        deliver(outcome, failure);
    }

    void registrationFailed(Throwable failure) {
        if (preparation) {
            if (!received.compareAndSet(false, true)) return;
            operation.complete(null);
        } else operation.requestCancellation();
        deliver(null, failure);
    }

    private void deliver(TaskOutcome outcome, Throwable failure) {
        if (ticket.get() == null || !signal.compareAndSet(null, new Signal(outcome, failure)))
            return;
        var recipient = ticket.get();
        if (recipient != null) recipient.wake();
        else signal.set(null);
    }

    Signal take() {
        detachTicket();
        return signal.getAndSet(null);
    }

    void detach() {
        detachTicket();
        signal.set(null);
    }

    private void detachTicket() {
        ticket.set(null);
    }
}
