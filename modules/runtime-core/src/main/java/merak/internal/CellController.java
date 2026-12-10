package merak.internal;

import merak.runtime.spi.CellContext;
import merak.runtime.spi.CellHandler;

/** 控制器仅持有中立owner上下文；实例不能被多个控制单元共享。 */
abstract class CellController<T> implements CellHandler<T> {
    private final CellContext<T> context;
    private MessageReceiver<T> receiver;
    private final java.util.concurrent.atomic.AtomicBoolean processing =
            new java.util.concurrent.atomic.AtomicBoolean();
    private boolean stopped;

    CellController(CellContext<T> context) {
        this.context = java.util.Objects.requireNonNull(context, "context");
    }

    protected final CellContext<T> context() {
        return context;
    }

    protected final MessageReceiver.Builder<T> messageBuilder() {
        return new MessageReceiver.Builder<>();
    }

    protected abstract MessageReceiver<T> createReceiver();

    private MessageReceiver<T> receiver() {
        if (receiver == null) {
            receiver = java.util.Objects.requireNonNull(createReceiver(), "receiver");
        }
        return receiver;
    }

    @Override
    public final void onMessage(T message) throws Exception {
        enter();
        try {
            if (stopped) {
                throw new IllegalStateException("Control cell has already stopped");
            }
            receiver().receiveMessage(message);
        } finally {
            processing.set(false);
        }
    }

    @Override
    public final void onStop() throws Exception {
        enter();
        try {
            if (!stopped) {
                stopped = true;
                receiver().stopped();
            }
        } finally {
            processing.set(false);
        }
    }

    private void enter() {
        context.assertOwner();
        if (!processing.compareAndSet(false, true)) {
            throw new IllegalStateException("Concurrent or reentrant control mutation");
        }
    }
}
