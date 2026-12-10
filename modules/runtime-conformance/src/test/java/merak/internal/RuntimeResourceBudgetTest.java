package merak.internal;

import merak.MerakConfigurator;
import org.junit.jupiter.api.Test;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class RuntimeResourceBudgetTest {
    @Test
    void replacingAWaiterReturnsOnlyItsUnusedNotificationAndUsesTheNewCredit() {
        var address = new merak.support.MailboxCellRef<Integer>(2);
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var waiting = budget.run(UUID.randomUUID())) {
            var lease = first.acquire(() -> fail("Already granted"), () -> {});
            var old = address.reserve();
            assertNull(waiting.acquire(() -> old.publish(-1), old::close));
            var next = address.reserve();
            assertNull(waiting.acquire(() -> next.publish(42), next::close));
            assertEquals(1, address.mailbox().snapshot().reserved());
            assertFalse(old.publish(-1));
            address.tell(1);
            assertThrows(RejectedExecutionException.class, address::reserve);
            lease.close();
            assertEquals(2, address.mailbox().snapshot().queued());
            waiting.stopWaiting();
            try (var ordinary = address.mailbox().poll()) {
                assertEquals(1, ordinary.message());
            }
            try (var ready = address.mailbox().poll()) {
                assertEquals(42, ready.message());
            }
            assertEquals(0, address.mailbox().snapshot().occupied());
        }
    }

    @Test
    void grantedSealedAndCancelledWaitersReturnUnusedNotificationCredits() {
        var address = new merak.support.MailboxCellRef<Integer>(1);
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var waiting = budget.run(UUID.randomUUID())) {
            var immediate = address.reserve();
            var lease = first.acquire(() -> immediate.publish(1), immediate::close);
            assertNotNull(lease);
            assertEquals(0, address.mailbox().snapshot().occupied());
            var cancelled = address.reserve();
            assertNull(waiting.acquire(() -> cancelled.publish(2), cancelled::close));
            waiting.stopWaiting();
            assertEquals(0, address.mailbox().snapshot().occupied());
            var closing = address.reserve();
            assertNull(waiting.acquire(() -> closing.publish(3), closing::close));
            budget.close();
            assertEquals(0, address.mailbox().snapshot().occupied());
            waiting.seal();
            var sealed = address.reserve();
            assertNull(waiting.acquire(() -> sealed.publish(4), sealed::close));
            assertEquals(0, address.mailbox().snapshot().occupied());
        }
    }

    @Test
    void selectedOldWakeupCannotPublishAfterItsWaiterWasReplacedAndGranted() throws Exception {
        var address = new merak.support.MailboxCellRef<Integer>(2);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var caller = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var waiting = budget.run(UUID.randomUUID())) {
            var lease = first.acquire(() -> {}, () -> {});
            var old = address.reserve();
            assertNull(
                    waiting.acquire(
                            () -> {
                                entered.countDown();
                                try {
                                    assertTrue(
                                            release.await(
                                                    5, java.util.concurrent.TimeUnit.SECONDS));
                                } catch (InterruptedException failure) {
                                    throw new AssertionError(failure);
                                }
                                assertFalse(old.publish(-1));
                            },
                            old::close));
            var selected = caller.submit(lease::close);
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            var next = address.reserve();
            assertNotNull(waiting.acquire(() -> next.publish(42), next::close));
            assertEquals(0, address.mailbox().snapshot().occupied());
            release.countDown();
            selected.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(0, address.mailbox().snapshot().occupied());
        } finally {
            release.countDown();
            caller.shutdownNow();
            assertTrue(caller.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    void provisionalExpansionSharesGlobalAndPerRunLimitsAndRollbackReturnsOnlyTheReservation() {
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var second = budget.run(UUID.randomUUID())) {
            first.admitNodes(1);
            second.admitNodes(1);
            var pending = first.reserveExpansionNodes(2);
            assertEquals(4, budget.snapshot(0).admittedNodes());
            assertEquals(2, CheckpointValues.number(first.checkpoint(), "reservedNodes"));
            assertEquals(1, CheckpointValues.number(first.checkpoint(), "nodes"));
            assertThrows(RejectedExecutionException.class, () -> second.admitExpansionNodes(1));
            assertThrows(RejectedExecutionException.class, () -> first.admitExpansionNodes(1));
            assertThrows(IllegalArgumentException.class, () -> first.reserveExpansionNodes(-1));
            assertEquals(4, budget.snapshot(0).admittedNodes());
            pending.close();
            pending.close();
            assertEquals(2, budget.snapshot(0).admittedNodes());
            assertThrows(CancellationException.class, pending::commit);
            first.admitExpansionNodes(2);
            assertEquals(3, first.checkpoint().require("nodes", Integer.class));
            assertEquals(4, budget.snapshot(0).admittedNodes());
        }
    }

    @Test
    void committingAReservationDoesNotChargeTwiceAndLaterCloseDoesNotRefundCommittedNodes() {
        try (var budget = budget();
                var run = budget.run(UUID.randomUUID())) {
            run.admitNodes(1);
            var pending = run.reserveExpansionNodes(1);
            assertEquals(2, budget.snapshot(0).admittedNodes());
            pending.commit();
            pending.close();
            assertEquals(2, run.checkpoint().require("nodes", Integer.class));
            assertEquals(2, budget.snapshot(0).admittedNodes());
            assertThrows(CancellationException.class, pending::commit);
            assertEquals(2, budget.snapshot(0).admittedNodes());
            var second = run.reserveExpansionNodes(1);
            assertThrows(RejectedExecutionException.class, () -> run.admitNodes(3));
            second.close();
            run.admitNodes(3);
            assertEquals(3, run.checkpoint().require("nodes", Integer.class));
            assertEquals(3, budget.snapshot(0).admittedNodes());
        }
    }

    @Test
    void sealingAndClosingTheRunMakeLateReservationCallbacksHarmless() {
        try (var budget = budget()) {
            var run = budget.run(UUID.randomUUID());
            run.admitNodes(1);
            var first = run.reserveExpansionNodes(1);
            var second = run.reserveExpansionNodes(1);
            run.seal();
            assertThrows(CancellationException.class, first::commit);
            first.close();
            assertEquals(2, budget.snapshot(0).admittedNodes());
            assertThrows(CancellationException.class, () -> run.reserveExpansionNodes(1));
            run.close();
            assertEquals(0, budget.snapshot(0).admittedNodes());
            second.close();
            first.close();
            assertThrows(CancellationException.class, second::commit);
            assertEquals(0, budget.snapshot(0).admittedNodes());
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(15)
    void competingReservationsCannotOversubscribeAndRollbackDoesNotAccumulate() throws Exception {
        var pool = java.util.concurrent.Executors.newFixedThreadPool(12);
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var second = budget.run(UUID.randomUUID())) {
            first.admitNodes(1);
            second.admitNodes(1);
            for (int round = 0; round < 10; round++) {
                var start = new java.util.concurrent.CountDownLatch(1);
                var accepted = new java.util.concurrent.CountDownLatch(12);
                var release = new java.util.concurrent.CountDownLatch(1);
                var count = new AtomicInteger();
                var jobs = new java.util.ArrayList<java.util.concurrent.Future<?>>();
                for (int index = 0; index < 12; index++) {
                    var run = index % 2 == 0 ? first : second;
                    jobs.add(
                            pool.submit(
                                    () -> {
                                        RunResources.ExpansionReservation reservation = null;
                                        try {
                                            start.await();
                                            try {
                                                reservation = run.reserveExpansionNodes(1);
                                                count.incrementAndGet();
                                            } catch (RejectedExecutionException expected) {
                                            } finally {
                                                accepted.countDown();
                                            }
                                            release.await();
                                        } catch (InterruptedException failure) {
                                            throw new AssertionError(failure);
                                        } finally {
                                            if (reservation != null) reservation.close();
                                        }
                                    }));
                }
                start.countDown();
                try {
                    assertTrue(accepted.await(5, java.util.concurrent.TimeUnit.SECONDS));
                    assertEquals(2, count.get());
                    assertEquals(4, budget.snapshot(0).admittedNodes());
                } finally {
                    release.countDown();
                }
                for (var job : jobs) job.get();
                assertEquals(2, budget.snapshot(0).admittedNodes());
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    private static RuntimeResourceBudget budget() {
        return new RuntimeResourceBudget(
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(2)
                        .queueCapacity(8)
                        .maxActiveJobs(1)
                        .build()
                        .toBuilder()
                        .maxNodesPerRun(3)
                        .maxAdmittedNodes(4)
                        .maxMaterializedNodes(1)
                        .maxResourceWaiters(2)
                        .build());
    }

    @Test
    void reservationGrowthIsAtomicAndSealedOrClosedRunsCannotReadmit() {
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var second = budget.run(UUID.randomUUID())) {
            first.admitNodes(2);
            first.admitNodes(1);
            second.admitNodes(2);
            assertEquals(4, budget.snapshot(0).admittedNodes());
            assertThrows(RejectedExecutionException.class, () -> first.admitNodes(3));
            assertEquals(4, budget.snapshot(0).admittedNodes());
            assertThrows(RejectedExecutionException.class, () -> second.admitNodes(4));
            assertThrows(IllegalArgumentException.class, () -> second.admitNodes(-1));
            assertEquals(2, budget.snapshot(0).nodeAdmissionRejections());
            first.close();
            first.close();
            assertEquals(2, budget.snapshot(0).admittedNodes());
            assertThrows(CancellationException.class, () -> first.admitNodes(1));
            second.admitNodes(3);
            second.seal();
            assertThrows(CancellationException.class, () -> second.admitNodes(3));
            assertNull(second.acquire(() -> fail("sealed run must not wait"), () -> {}));
        }
    }

    @Test
    void fifoSurvivesNotificationRacesAndCancelTransfersTheHead() {
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var second = budget.run(UUID.randomUUID());
                var third = budget.run(UUID.randomUUID());
                var overflow = budget.run(UUID.randomUUID())) {
            var secondSignals = new AtomicInteger();
            var thirdSignals = new AtomicInteger();
            var lease = first.acquire(() -> fail("first acquired immediately"), () -> {});
            assertNotNull(lease);
            assertNull(second.acquire(secondSignals::incrementAndGet, () -> {}));
            assertNull(third.acquire(thirdSignals::incrementAndGet, () -> {}));
            assertThrows(
                    RejectedExecutionException.class, () -> overflow.acquire(() -> {}, () -> {}));
            assertEquals(2, budget.snapshot(0).waitingRuns());
            assertEquals(1, budget.snapshot(0).waitingRejections());
            lease.close();
            lease.close();
            assertEquals(1, secondSignals.get());
            assertEquals(0, thirdSignals.get());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> first.acquire(() -> fail("rejected waiter must not wake"), () -> {}));
            second.stopWaiting();
            assertEquals(1, thirdSignals.get());
            assertNull(first.acquire(() -> {}, () -> {}));
            assertEquals(1, thirdSignals.get());
            var next = third.acquire(thirdSignals::incrementAndGet, () -> {});
            assertNotNull(next);
            assertEquals(1, budget.snapshot(0).reservedNodeCells());
            first.stopWaiting();
            third.close();
            assertEquals(0, budget.snapshot(0).reservedNodeCells());
            assertEquals(2, budget.snapshot(0).materializationGrants());
            assertEquals(2, budget.snapshot(0).materializationReleases());
            assertEquals(0, budget.snapshot(0).waitingRuns());
        }
    }

    @Test
    void notifiedWaiterCanRequeueBehindAnotherWaiterAndReceiveAnotherWakeup() {
        try (var budget = budget();
                var first = budget.run(UUID.randomUUID());
                var second = budget.run(UUID.randomUUID());
                var third = budget.run(UUID.randomUUID())) {
            var wakes = new AtomicInteger();
            var thirdWakes = new AtomicInteger();
            var initial = first.acquire(() -> {}, () -> {});
            assertNull(second.acquire(wakes::incrementAndGet, () -> {}));
            assertNull(third.acquire(thirdWakes::incrementAndGet, () -> {}));
            initial.close();
            var acquired = second.acquire(wakes::incrementAndGet, () -> {});
            assertNotNull(acquired);
            assertNull(second.acquire(wakes::incrementAndGet, () -> {}));
            acquired.close();
            assertEquals(1, thirdWakes.get());
            var other = third.acquire(thirdWakes::incrementAndGet, () -> {});
            assertNotNull(other);
            other.close();
            assertEquals(2, wakes.get());
            assertNotNull(second.acquire(wakes::incrementAndGet, () -> {}));
        }
    }

    @Test
    void parentQuotaAndCloseKeepLiveReservationsUntilExplicitRelease() {
        var budget = budget();
        UUID first = UUID.randomUUID(), second = UUID.randomUUID();
        budget.startRunCell(first);
        assertThrows(RejectedExecutionException.class, () -> budget.startRunCell(second));
        budget.stopRunCell(first);
        budget.startRunCell(second);
        try (var run = budget.run(first)) {
            run.admitNodes(2);
            var lease = run.acquire(() -> {}, () -> {});
            assertNotNull(lease);
            budget.close();
            assertTrue(budget.snapshot(1).closed());
            assertEquals(1, budget.snapshot(1).reservedRunCells());
            assertEquals(1, budget.snapshot(1).reservedNodeCells());
            assertNull(run.acquire(() -> fail("closed budget"), () -> {}));
            assertThrows(RejectedExecutionException.class, () -> run.admitNodes(3));
            assertThrows(RejectedExecutionException.class, () -> budget.startRunCell(first));
        }
        budget.systemTerminated();
        assertEquals(0, budget.snapshot(0).reservedRunCells());
        assertEquals(0, budget.snapshot(0).admittedNodes());
        assertEquals(0, budget.snapshot(0).reservedNodeCells());
    }
}
