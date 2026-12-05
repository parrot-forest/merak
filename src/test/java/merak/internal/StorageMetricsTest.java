package merak.internal;

import merak.api.DurabilityException;
import merak.graph.GraphRegistry;
import merak.metrics.Metrics;
import merak.store.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

@Timeout(15)
class StorageMetricsTest {
    @Test
    void boundedQueueRecordsActualDelaysRejectionsAndFailureCategoriesWithoutPayloads()
            throws Exception {
        var metrics = Metrics.create();
        var id = UUID.randomUUID();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var dispatcher =
                new StorageDispatcher(
                        new DurabilityOptions(
                                mock(RunStore.class),
                                new GraphRegistry(),
                                1,
                                2,
                                8,
                                8,
                                Duration.ofSeconds(5)),
                        "metrics-store",
                        metrics);
        var first = new CompletableFuture<Integer>();
        var second = new CompletableFuture<Integer>();
        try {
            dispatcher.execute(
                    id,
                    () -> {
                        entered.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            throw new IllegalStateException(failure);
                        }
                        return 42;
                    },
                    (value, failure) -> {
                        if (failure == null) first.complete(value);
                        else first.completeExceptionally(failure);
                    });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            dispatcher.execute(
                    id,
                    () -> {
                        throw new DurabilityException(
                                id, DurabilityException.Reason.UNKNOWN_COMMIT);
                    },
                    (Integer value, Throwable failure) -> second.completeExceptionally(failure));
            assertThrows(
                    RejectedExecutionException.class,
                    () ->
                            dispatcher.execute(
                                    id,
                                    () -> fail("Rejected operation ran"),
                                    (value, failure) -> fail("Rejected callback ran")));
            var before = metrics.snapshot().storage();
            assertEquals(2, before.accepted());
            assertEquals(1, before.rejected());
            assertEquals(0, before.completed());
            release.countDown();
            assertEquals(42, first.get(5, TimeUnit.SECONDS));
            assertInstanceOf(
                    DurabilityException.class,
                    assertThrows(ExecutionException.class, () -> second.get(5, TimeUnit.SECONDS))
                            .getCause());
            var after = metrics.snapshot().storage();
            assertEquals(2, after.completed());
            assertEquals(1, after.failures());
            assertEquals(
                    1, after.failuresByReason().get(DurabilityException.Reason.UNKNOWN_COMMIT));
            assertTrue(after.queueNanos() > 0);
            assertTrue(after.operationNanos() > 0);
            assertEquals(0, before.completed());
            assertThrows(
                    UnsupportedOperationException.class, () -> after.failuresByReason().clear());
            assertFalse(after.toString().contains(id.toString()));
        } finally {
            release.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }
}
