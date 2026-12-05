package merak.external.virtual;

import merak.external.BlockingDispatcher;
import merak.external.executor.BoundedBlockingDispatcher;
import java.util.concurrent.Executors;

/** JDK21 task-per-virtual-thread execution with the same bounded admission and physical-exit accounting. */
public final class VirtualBlockingDispatcher {
    private VirtualBlockingDispatcher() {}

    public static BlockingDispatcher create(int concurrency, int queueCapacity) {
        if (concurrency < 1 || queueCapacity < 0)
            throw new IllegalArgumentException("Invalid dispatcher capacity");
        return BoundedBlockingDispatcher.owned(
                Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("merak-external-virtual-", 0).factory()),
                concurrency,
                queueCapacity);
    }
}
