package merak.internal;

import merak.MerakConfigurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class AsyncOperationsTest {
    @Test
    void categoryAndGlobalLimitsAreAtomicAndSnapshotsAreImmutable() {
        var operations = new AsyncOperations(2, Map.of("http", 1));
        var first = operations.acquire("http");
        var snapshot = operations.snapshot();
        assertThrows(RejectedExecutionException.class, () -> operations.acquire("http"));
        var second = operations.acquire("db");
        assertThrows(RejectedExecutionException.class, () -> operations.acquire("other"));
        assertEquals(Map.of("http", 1, "db", 1), operations.snapshot().inFlightByCategory());
        assertEquals(Map.of("http", 1), snapshot.inFlightByCategory());
        assertThrows(
                UnsupportedOperationException.class, () -> snapshot.categoryLimits().put("bad", 1));
        assertThrows(
                UnsupportedOperationException.class, () -> snapshot.inFlightByCategory().clear());
        first.complete(null);
        first.complete(new IllegalStateException());
        second.complete(new IllegalArgumentException());
        assertEquals(0, operations.snapshot().inFlight());
        assertTrue(operations.snapshot().inFlightByCategory().isEmpty());
        assertEquals(2, operations.snapshot().completed());
        assertEquals(2, operations.snapshot().rejected());
    }

    @Test
    void cancellationIsNotCompletionAndAcknowledgementIsIdempotent() {
        var operations = new AsyncOperations(1, Map.of());
        var lease = operations.acquire("sdk");
        lease.requestCancellation();
        lease.requestCancellation();
        lease.complete(
                new CompletionException(new ExecutionException(new CancellationException())));
        assertEquals(1, operations.snapshot().cancellationPending());
        assertThrows(RejectedExecutionException.class, () -> operations.acquire("sdk"));
        assertTrue(lease.acknowledgeCancellation());
        assertFalse(lease.acknowledgeCancellation());
        lease.complete(null);
        assertEquals(1, operations.snapshot().cancellationAcknowledged());
        assertEquals(0, operations.snapshot().completed());
        assertEquals(0, operations.snapshot().cancellationPending());
        var next = operations.acquire("sdk");
        next.requestCancellation();
        next.complete(null);
        assertEquals(1, operations.snapshot().completed());
        assertEquals(0, operations.snapshot().cancellationPending());
    }

    @Test
    void closeCountsUnknownOperationsAsAbandonedAndCannotBeReopened() {
        var operations = new AsyncOperations(2, Map.of());
        var first = operations.acquire("a");
        var second = operations.acquire("b");
        first.requestCancellation();
        operations.close();
        operations.close();
        first.complete(null);
        assertFalse(second.acknowledgeCancellation());
        var snapshot = operations.snapshot();
        assertTrue(snapshot.closed());
        assertEquals(2, snapshot.abandoned());
        assertEquals(0, snapshot.inFlight());
        assertEquals(0, snapshot.completed());
        assertEquals(0, snapshot.cancellationPending());
        assertThrows(RejectedExecutionException.class, () -> operations.acquire("a"));
    }

    @Test
    void malformedLimitsAndCategoriesFailBeforeReservationAndConfigurationCopiesTheMap() {
        for (String category : List.of("", " ", " a", "a ", "a".repeat(129))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new AsyncOperations(1, Map.of(category, 1)));
            var operations = new AsyncOperations(1, Map.of());
            assertThrows(IllegalArgumentException.class, () -> operations.acquire(category));
            assertEquals(0, operations.snapshot().accepted());
        }
        assertThrows(IllegalArgumentException.class, () -> new AsyncOperations(0, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new AsyncOperations(1, Map.of("a", 0)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .maxInFlightAsyncOperations(0)
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .asyncCategoryLimits(null)
                                .build()
                                .validate());
        var many = new HashMap<String, Integer>();
        for (int i = 0; i < 1025; i++) many.put("c" + i, 1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .asyncCategoryLimits(many)
                                .build()
                                .validate());
        var source = new HashMap<>(Map.of("a", 1));
        var config = merak.RuntimeTestConfiguration.builder().asyncCategoryLimits(source).build();
        config.validate();
        source.put("a", 100);
        assertEquals(Map.of("a", 1), config.asyncCategoryLimits());
    }

    @Test
    @Timeout(10)
    void competingReservationsAndAcknowledgementCannotOversubscribeOrDoubleRelease()
            throws Exception {
        var operations = new AsyncOperations(3, Map.of("sdk", 2));
        var successes = new AtomicInteger();
        var pool = Executors.newFixedThreadPool(12);
        try {
            for (int round = 0; round < 30; round++) {
                var gate = new CountDownLatch(1);
                var held = new CountDownLatch(12);
                var release = new CountDownLatch(1);
                var jobs = new ArrayList<Future<?>>();
                for (int i = 0; i < 12; i++)
                    jobs.add(
                            pool.submit(
                                    () -> {
                                        try {
                                            gate.await();
                                            AsyncOperations.Lease lease = null;
                                            try {
                                                lease = operations.acquire("sdk");
                                                successes.incrementAndGet();
                                            } catch (RejectedExecutionException expected) {
                                            } finally {
                                                held.countDown();
                                            }
                                            release.await();
                                            if (lease != null) {
                                                lease.requestCancellation();
                                                lease.acknowledgeCancellation();
                                                lease.complete(null);
                                            }
                                        } catch (InterruptedException failure) {
                                            throw new AssertionError(failure);
                                        }
                                    }));
                gate.countDown();
                assertTrue(held.await(3, TimeUnit.SECONDS));
                try {
                    assertEquals(2, operations.snapshot().inFlight());
                } finally {
                    release.countDown();
                }
                for (var job : jobs) job.get();
                assertEquals(0, operations.snapshot().inFlight());
            }
            assertEquals(60, successes.get());
            assertEquals(60, operations.snapshot().cancellationAcknowledged());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(10)
    void completionRacingAcknowledgementReleasesOneLeaseAndOldCategoriesDoNotAccumulate()
            throws Exception {
        var operations = new AsyncOperations(1, Map.of());
        var pool = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 100; round++) {
                var lease = operations.acquire("c" + round);
                lease.requestCancellation();
                var gate = new CountDownLatch(1);
                var complete =
                        pool.submit(
                                () -> {
                                    try {
                                        gate.await();
                                        lease.complete(null);
                                    } catch (InterruptedException e) {
                                        throw new AssertionError(e);
                                    }
                                });
                var acknowledge =
                        pool.submit(
                                () -> {
                                    try {
                                        gate.await();
                                        lease.acknowledgeCancellation();
                                    } catch (InterruptedException e) {
                                        throw new AssertionError(e);
                                    }
                                });
                gate.countDown();
                complete.get();
                acknowledge.get();
                assertEquals(0, operations.snapshot().inFlight());
                assertEquals(0, operations.snapshot().cancellationPending());
                assertTrue(operations.snapshot().inFlightByCategory().isEmpty());
            }
            assertEquals(
                    100,
                    operations.snapshot().completed()
                            + operations.snapshot().cancellationAcknowledged());
        } finally {
            pool.shutdownNow();
        }
    }
}
