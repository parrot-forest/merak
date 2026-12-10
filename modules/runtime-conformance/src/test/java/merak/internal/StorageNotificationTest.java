package merak.internal;

import merak.graph.GraphRegistry;
import merak.metrics.Metrics;
import merak.store.DurabilityOptions;
import merak.store.RunStore;
import merak.support.MailboxCellRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

@Timeout(15)
class StorageNotificationTest {
    private StorageDispatcher dispatcher() {
        return new StorageDispatcher(
                new DurabilityOptions(
                        mock(RunStore.class),
                        new GraphRegistry(),
                        1,
                        2,
                        8,
                        8,
                        Duration.ofSeconds(5)),
                "notification-storage",
                Metrics.create());
    }

    @Test
    void fullControlCapacityRejectsBeforeAStoreOperationIsEnqueued() throws Exception {
        var dispatcher = dispatcher();
        var address = new MailboxCellRef<Integer>(1);
        var held = address.reserve();
        AtomicInteger writes = new AtomicInteger();
        try {
            assertThrows(
                    RejectedExecutionException.class,
                    () ->
                            dispatcher.executeNotification(
                                    UUID.randomUUID(),
                                    writes::incrementAndGet,
                                    address,
                                    (value, failure) -> value));
            assertEquals(0, writes.get());
            assertEquals(0, dispatcher.snapshot().accepted());
        } finally {
            held.close();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void acceptedStoreResultSurvivesSealingAndOrdinaryMailboxSaturation() throws Exception {
        var dispatcher = dispatcher();
        var address = new MailboxCellRef<Integer>(2);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try {
            dispatcher.executeNotification(
                    UUID.randomUUID(),
                    () -> {
                        entered.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            throw new AssertionError(failure);
                        }
                        return 42;
                    },
                    address,
                    (value, failure) -> value);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            address.tell(1);
            assertThrows(RejectedExecutionException.class, address::reserve);
            address.mailbox().seal();
            dispatcher.close();
            release.countDown();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            try (var ordinary = address.mailbox().poll()) {
                assertEquals(1, ordinary.message());
            }
            try (var completed = address.mailbox().poll()) {
                assertEquals(42, completed.message());
            }
            assertTrue(address.mailbox().snapshot().drained());
        } finally {
            release.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void dispatcherRejectionRollsBackItsPreallocatedNotification() throws Exception {
        var dispatcher = dispatcher();
        var address = new MailboxCellRef<Integer>(1);
        dispatcher.close();
        assertThrows(
                RejectedExecutionException.class,
                () ->
                        dispatcher.executeNotification(
                                UUID.randomUUID(), () -> 1, address, (value, failure) -> value));
        assertEquals(0, address.mailbox().snapshot().occupied());
        assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
    }
}
