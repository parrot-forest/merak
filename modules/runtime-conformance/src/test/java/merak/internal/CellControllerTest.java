package merak.internal;

import merak.runtime.spi.CellContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@Timeout(15)
class CellControllerTest {
    @SuppressWarnings("unchecked")
    private CellContext<Integer> context() {
        return mock(CellContext.class);
    }

    @Test
    void faultyBackendCannotEnterTheSameControllerConcurrently() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger mutations = new AtomicInteger();
        CellController<Integer> controller =
                new CellController<>(context()) {
                    @Override
                    protected MessageReceiver<Integer> createReceiver() {
                        return messageBuilder()
                                .onMessage(
                                        Integer.class,
                                        value -> {
                                            entered.countDown();
                                            assertTrue(release.await(5, TimeUnit.SECONDS));
                                            mutations.incrementAndGet();
                                        })
                                .build();
                    }
                };
        var executor = Executors.newSingleThreadExecutor();
        try {
            var running =
                    executor.submit(
                            () -> {
                                controller.onMessage(1);
                                return null;
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, () -> controller.onMessage(2));
            release.countDown();
            running.get(5, TimeUnit.SECONDS);
            assertEquals(1, mutations.get());
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void cleanupRunsOnceAndStoppedControllerRejectsLateMutation() throws Exception {
        AtomicInteger cleanup = new AtomicInteger();
        AtomicInteger mutations = new AtomicInteger();
        CellController<Integer> controller =
                new CellController<>(context()) {
                    @Override
                    protected MessageReceiver<Integer> createReceiver() {
                        return messageBuilder()
                                .onMessage(Integer.class, value -> mutations.incrementAndGet())
                                .onStop(cleanup::incrementAndGet)
                                .build();
                    }
                };
        controller.onMessage(1);
        controller.onStop();
        controller.onStop();
        assertThrows(IllegalStateException.class, () -> controller.onMessage(2));
        assertEquals(1, cleanup.get());
        assertEquals(1, mutations.get());
    }

    @Test
    void ownerRejectionOccursBeforeAnyStateMutation() {
        CellContext<Integer> context = context();
        doThrow(new IllegalStateException("wrong owner")).when(context).assertOwner();
        CellController<Integer> controller =
                new CellController<>(context) {
                    @Override
                    protected MessageReceiver<Integer> createReceiver() {
                        fail("Wrong owner must not initialize mutable state");
                        return null;
                    }
                };
        assertThrows(IllegalStateException.class, () -> controller.onMessage(1));
    }
}
