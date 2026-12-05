package merak.external.virtual;

import merak.external.CallOptions;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class VirtualDispatcherTest extends merak.external.executor.DispatcherTest {
    @Override
    protected merak.external.BlockingDispatcher create(int concurrency, int capacity) {
        return VirtualBlockingDispatcher.create(concurrency, capacity);
    }

    @Test
    void actualVirtualThreadRetainsItsPermitAfterInterruptUntilExit() throws Exception {
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        try (var dispatcher = VirtualBlockingDispatcher.create(1, 0)) {
            var call =
                    dispatcher.submit(
                            () -> {
                                assertTrue(Thread.currentThread().isVirtual());
                                entered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                return 42;
                            },
                            CallOptions.within(Duration.ofSeconds(5)));
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                call.cancel();
                assertFalse(call.settled().toCompletableFuture().isDone());
                assertThrows(
                        RejectedExecutionException.class,
                        () ->
                                dispatcher.submit(
                                        () -> 1, CallOptions.within(Duration.ofSeconds(1))));
            } finally {
                release.countDown();
            }
            call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(0, dispatcher.snapshot().active());
        }
    }
}
